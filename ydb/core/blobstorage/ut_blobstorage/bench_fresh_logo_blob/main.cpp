#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompact.h>

#include <util/stream/output.h>

#include <algorithm>
#include <chrono>
#include <vector>

namespace {
    using TClock = std::chrono::steady_clock;
    using TChange = THullChange<TKeyLogoBlob, TMemRecLogoBlob>;
    using TFreshSnapshot = TFreshSegmentSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;

    constexpr ui32 StreamCount = 64;
    constexpr ui32 Prefill = 8192;
    constexpr ui32 Writes = 32768;
    constexpr ui32 PayloadBytes = 2048;
    constexpr ui32 QueueDepth = 16;

    struct TScanMerger {
        ui64 Records = 0;
        ui64 Payload = 0;

        static constexpr bool HaveToMergeData() { return true; }

        void AddFromFresh(const TMemRecLogoBlob&, const TRope* data, const TKeyLogoBlob&, ui64) {
            ++Records;
            if (data) {
                Payload += data->GetSize();
            }
        }
    };

    void ReportLatency(const char* phase, std::vector<double> samples) {
        std::sort(samples.begin(), samples.end());
        auto percentile = [&](size_t perMille) {
            return samples[(samples.size() * perMille + 999) / 1000 - 1];
        };
        Cout << phase << " samples=" << samples.size()
            << " p50_us=" << percentile(500)
            << " p99_us=" << percentile(990)
            << " p99.9_us=" << percentile(999) << Endl;
    }

    void RunVMultiPut() {
        constexpr ui32 batchSize = 16;
        static_assert(Prefill % batchSize == 0 && Writes % batchSize == 0);
        TEnvironmentSetup env(true, GetErasureTypeByString("none"));
        const auto test = InitTest(env);
        const auto disk = test.Info->GetVDiskId(0);
        const auto queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 0);
        const TString payload(PayloadBytes, 'x');
        const auto put = [&](ui64 first) {
            auto request = std::make_unique<TEvBlobStorage::TEvVMultiPut>(
                disk, TInstant::Max(), NKikimrBlobStorage::TabletLog, false, &first);
            for (ui32 i = 0; i < batchSize; ++i) {
                const TLogoBlobID id(1000, 1, first + i + 1, 0, PayloadBytes, 0, 1);
                request->AddVPut(id, TRcBuf(payload), nullptr, false, false, false, nullptr, {}, false);
            }
            env.Runtime->Send(IEventHandle::Create(queue, test.Edge, request.release()), queue.NodeId());
            auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVMultiPutResult>(
                test.Edge, false, env.Runtime->GetClock() + TDuration::Seconds(10));
            Y_ABORT_UNLESS(reply);
            const auto& record = reply->Get()->Record;
            Y_ABORT_UNLESS(record.GetStatus() == NKikimrProto::OK && record.HasCookie()
                && record.GetCookie() == first && record.ItemsSize() == batchSize, "%s", record.ShortDebugString().c_str());
            for (const auto& item : record.GetItems()) {
                Y_ABORT_UNLESS(item.GetStatus() == NKikimrProto::OK);
            }
        };
        for (ui32 first = 0; first < Prefill; first += batchSize) {
            put(first);
        }

        std::vector<double> samples;
        samples.reserve(Writes / batchSize);
        const auto start = TClock::now();
        for (ui32 first = Prefill; first < Prefill + Writes; first += batchSize) {
            const auto sent = TClock::now();
            put(first);
            samples.push_back(std::chrono::duration<double, std::micro>(TClock::now() - sent).count());
        }
        const auto seconds = std::chrono::duration<double>(TClock::now() - start).count();
        Cout << "vmultiput batch_size=" << batchSize << " payload_bytes=" << PayloadBytes
            << " writes=" << Writes << " items_per_sec=" << Writes / seconds << Endl;
        ReportLatency("vmultiput", std::move(samples));
    }

    ui32 Run(bool enableBTree) {
        TTestCtxBase ctx({
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.FreshCompThresholdLogoBlobs = 32_MB;
                config.FreshUseDreg = false;
            },
            .PDiskChunkSize = 32_MB,
            .VDiskFreshLogoBlobBTreeNumLeadingDisks = enableBTree ? 1u : 0u,
        });
        ctx.CreateOneGroup();
        auto& env = *ctx.Env;
        auto& runtime = *env.Runtime;
        auto info = env.GetGroupInfo(ctx.GroupId);
        const TVDiskID disk = info->GetVDiskId(0);
        const TActorId service = info->GetActorId(0);
        const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::PutTabletLog, 0);
        const TActorId edge = runtime.AllocateEdgeActor(queue.NodeId());
        const TString payload(PayloadBytes, 'x');

        auto current = [&] {
            return env.SyncQuery<TEvVDiskStatResponse, TEvVDiskStatRequest>(
                service)->Record.statistic().logoblobs().fresh().current().index_and_data();
        };
        NMonitoring::TDynamicCounters::TCounterPtr freshBytes;
        env.AggregateVDiskCountersWithCallback(env.StoragePoolName, ctx.NodeCount, ctx.PDiskLayout.size(),
            ctx.GroupId, ctx.PDiskLayout, [&](const auto& counters) {
                const auto memHull = counters->FindSubgroup("subsystem", "memhull");
                Y_ABORT_UNLESS(memHull);
                freshBytes = memHull->FindCounter("MemTotal:FreshIndex");
                return 0;
            });
        Y_ABORT_UNLESS(freshBytes);
        const ui64 baseline = freshBytes->Val();
        ui64 peak = baseline;
        ui32 rotations = 0;
        bool measureScan = false;
        TScanMerger scan;
        double scanSeconds = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            peak = Max(peak, ui64(freshBytes->Val()));
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvCutLog:
                    // Measure size-driven rotations without the mock PDisk's 1 MiB log pressure.
                    return false;
                case TEvBlobStorage::EvFreshCompactionStarted:
                    ++rotations;
                    break;
                case TEvBlobStorage::EvHullChange:
                    if (const auto* change = dynamic_cast<const TChange*>(event->GetBase());
                            change && change->FreshCompaction) {
                        Y_ABORT_UNLESS(!change->Aborted && change->FreshSegment);
                        if (measureScan) {
                            auto snapshot = change->FreshSegment->GetSnapshot();
                            TFreshSnapshot::TForwardIterator it({}, &snapshot);
                            const auto start = TClock::now();
                            for (it.SeekToFirst(); it.Valid();) {
                                it.PutToMergerAndAdvance(&scan);
                            }
                            scanSeconds += std::chrono::duration<double>(TClock::now() - start).count();
                        }
                    }
                    break;
            }
            return true;
        };

        auto put = [&](ui32 first, ui32 count, std::vector<double>* samples) {
            std::vector<TClock::time_point> sent(samples ? count : 0);
            const auto issue = [&](ui32 slot) {
                const ui64 cookie = first + slot;
                const ui32 stream = cookie % StreamCount;
                const TLogoBlobID id(1000 + stream / 4, 1, cookie / StreamCount + 1, stream % 4, PayloadBytes, 0, 1);
                auto event = std::make_unique<TEvBlobStorage::TEvVPut>(id, TRope(payload), disk, false, &cookie,
                    TInstant::Max(), NKikimrBlobStorage::TabletLog, false);
                if (samples) {
                    sent[slot] = TClock::now();
                }
                runtime.Send(IEventHandle::Create(queue, edge, event.release()), queue.NodeId());
            };
            const ui32 depth = Min(count, QueueDepth);
            for (ui32 slot = 0; slot < depth; ++slot) {
                issue(slot);
            }
            for (ui32 completed = 0; completed < count; ++completed) {
                auto result = runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge, false);
                const auto received = samples ? TClock::now() : TClock::time_point{};
                const auto& record = result->Get()->Record;
                Y_ABORT_UNLESS(record.GetStatus() == NKikimrProto::OK);
                if (samples) {
                    const ui64 slot = record.GetCookie() - first;
                    Y_ABORT_UNLESS(slot < count);
                    samples->push_back(std::chrono::duration<double, std::micro>(received - sent[slot]).count());
                }
                if (completed + depth < count) {
                    issue(completed + depth);
                }
            }
        };

        const TString snapshotId = "bench";
        put(0, Prefill, nullptr);
        const auto before = current();
        Y_ABORT_UNLESS(before.inserted_elements(), "snapshot would capture an empty mutable segment");
        const auto take = env.SyncQuery<TEvBlobStorage::TEvVTakeSnapshotResult, TEvBlobStorage::TEvVTakeSnapshot>(
            service, disk, snapshotId, 3600);
        Y_ABORT_UNLESS(take->Record.GetStatus() == NKikimrProto::OK);
        const ui32 rotationsAtCapture = rotations;

        std::vector<double> first;
        first.reserve(StreamCount);
        put(Prefill, StreamCount, &first);
        const auto after = current();
        Y_ABORT_UNLESS(after.first_lsn() == before.first_lsn() &&
            after.inserted_elements() == before.inserted_elements() + StreamCount && rotations == rotationsAtCapture,
            "first timed puts did not land in the captured segment");

        std::vector<double> subsequent;
        subsequent.reserve(Writes - StreamCount);
        put(Prefill + StreamCount, Writes - StreamCount, &subsequent);
        env.Sim(TDuration::Seconds(1));
        const ui32 timedRotations = rotations - rotationsAtCapture;

        measureScan = true;
        env.CompactVDisk(service, true);
        measureScan = false;
        env.Sim();
        Y_ABORT_UNLESS(scan.Records && scan.Payload && scanSeconds > 0);
        const ui64 retained = freshBytes->Val();
        const auto release = env.SyncQuery<TEvBlobStorage::TEvVReleaseSnapshotResult, TEvBlobStorage::TEvVReleaseSnapshot>(
            service, disk, snapshotId);
        Y_ABORT_UNLESS(release->Record.GetStatus() == NKikimrProto::OK);
        env.Sim();

        Cout << (enableBTree ? "btree" : "skiplist") << " prefill=" << Prefill
            << " records_in_captured_segment=" << before.inserted_elements() << " writes=" << Writes
            << " streams=" << StreamCount << " payload_bytes=" << PayloadBytes << " queue_depth=" << QueueDepth
            << " timed_rotations=" << timedRotations << Endl;
        auto all = first;
        all.insert(all.end(), subsequent.begin(), subsequent.end());
        ReportLatency("all", std::move(all));
        ReportLatency("first", std::move(first));
        ReportLatency("subsequent", std::move(subsequent));
        Cout << "compaction_input_records=" << scan.Records << " compaction_input_records_per_sec=" << scan.Records / scanSeconds
            << " baseline_index_bytes=" << baseline << " peak_index_bytes=" << peak
            << " retained_index_bytes=" << retained << " after_release_index_bytes=" << freshBytes->Val() << Endl;
        runtime.FilterFunction = {};
        runtime.DestroyActor(edge);
        return before.inserted_elements();
    }
}

int main(int argc, char** argv) {
    if (argc == 2 && TStringBuf(argv[1]) == "--vmultiput") {
        RunVMultiPut();
        return 0;
    }
    const ui32 skipListRecords = Run(false);
    const ui32 btreeRecords = Run(true);
    Y_ABORT_UNLESS(skipListRecords == btreeRecords, "captured segments differ in size");
}
