// CPU cost of the Fresh index of a single VDisk under the write load: its own puts plus sync data from its peers,
// the latter applied either record by record or as appendices.

#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogformat.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgwriter.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>

#include <util/random/fast.h>
#include <util/stream/format.h>
#include <util/stream/output.h>
#include <util/string/cast.h>

#include <algorithm>
#include <chrono>

namespace NKikimr {
namespace {

using TSegment = TFreshSegment<TKeyLogoBlob, TMemRecLogoBlob>;
using TClock = std::chrono::steady_clock;

constexpr ui32 Streams = 64; // tablet and channel pairs written in parallel
constexpr ui32 ChannelsPerTablet = 4;
constexpr ui32 GroupBlobs = 65'536; // per Fresh segment, written to the whole group

struct TGeometry {
    const char* Name;
    ui32 Disks;
    ui32 Parts;
};

struct TInterval {
    TVector<TLogoBlobID> Own;
    TVector<TString> Fragments; // one per peer
};

struct TTrace {
    TVector<TInterval> Intervals;
    ui64 OwnRecords = 0;
    ui64 SyncRecords = 0;
};

// Every blob goes to Parts of Disks, this disk is number 0. Between two rounds of sync the group writes blobsPerSync blobs.
TTrace MakeTrace(const TVDiskContext& vctx, const TGeometry& geometry, ui32 blobsPerSync) {
    TReallyFastRng32 rng(1);
    TTrace trace;
    TVector<ui32> steps(Streams);
    char buf[NSyncLog::MaxRecFullSize];
    for (ui32 first = 0; first < GroupBlobs; first += blobsPerSync) {
        TVector<NSyncLog::TNaiveFragmentWriter> writers(geometry.Disks);
        TInterval& interval = trace.Intervals.emplace_back();
        for (ui32 i = first; i < Min(first + blobsPerSync, GroupBlobs); ++i) {
            const ui32 stream = i % Streams;
            TLogoBlobID id;
            do {
                id = TLogoBlobID(1 + stream / ChannelsPerTablet, 1, ++steps[stream], stream % ChannelsPerTablet, 4096, 0);
            } while (!TIngress::MustKnowAboutLogoBlob(vctx.Top.get(), vctx.ShortSelfVDisk, id));
            const ui32 shift = rng.Uniform(geometry.Disks);
            for (ui32 part = 0; part < geometry.Parts; ++part) {
                const ui32 disk = (shift + part) % geometry.Disks;
                if (disk == 0) {
                    interval.Own.push_back(id);
                    ++trace.OwnRecords;
                } else {
                    const ui32 size = NSyncLog::TSerializeRoutines::SetLogoBlob(vctx.Top->GType, buf, i + 1, id,
                        TIngress(ui64(1) << part));
                    writers[disk].Push(reinterpret_cast<const NSyncLog::TRecordHdr*>(buf), size);
                    ++trace.SyncRecords;
                }
            }
        }
        for (auto& writer : writers) {
            if (writer.GetSize()) {
                writer.Finish(&interval.Fragments.emplace_back());
            }
        }
    }
    return trace;
}

struct TTimes {
    double Own = 0;     // Skeleton: inserts of own records
    double Apply = 0;   // Skeleton: applying sync data
    double Prepare = 0; // syncer actor: decoding and sorting
    double Merge = 0;   // batch pool: merging appendices
    double Scan = 0;    // batch pool: reading the segment for compaction
    double Destroy = 0; // batch pool

    double Skeleton() const { return Own + Apply; }
    double Total() const { return Own + Apply + Prepare + Merge + Scan + Destroy; }
};

template <class TCallback>
void Measure(double& to, TCallback&& callback) {
    const auto start = TClock::now();
    callback();
    to += std::chrono::duration<double, std::nano>(TClock::now() - start).count();
}

struct TScanMerger {
    ui64 Hash = 0;
    ui64 Ingress = 0;
    static constexpr bool HaveToMergeData() { return false; }
    void AddFromFresh(const TMemRecLogoBlob& memRec, const TRope*, const TKeyLogoBlob&, ui64) {
        Ingress |= memRec.GetIngress().Raw();
    }
    void Finish(const TKeyLogoBlob& key) {
        Hash = Hash * 31 + key.LogoBlobID().Hash();
        Hash = Hash * 31 + std::exchange(Ingress, 0);
    }
};

struct TResult {
    TTimes Times;
    ui64 IndexBytes = 0;
    ui64 Keys = 0;
    ui64 Hash = 0;
};

TResult Run(TTestContexts& contexts, const TTrace& trace, bool btree, bool appendix) {
    const auto hullCtx = contexts.GetHullCtx();
    const auto vctx = contexts.GetVCtx();
    hullCtx->VCfg->UseFreshLogoBlobBTree = btree;
    auto arena = std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate);
    auto segment = MakeIntrusive<TSegment>(hullCtx, ui64(1) << 30, TInstant::Zero(), arena);
    const i64 before = vctx->FreshIndex.GetCounter()->Val();

    TResult res;
    TTimes& times = res.Times;
    ui64 lsn = 1;
    for (const TInterval& interval : trace.Intervals) {
        Measure(times.Own, [&] {
            for (const TLogoBlobID& id : interval.Own) {
                segment->Put(lsn++, TKeyLogoBlob(id), TMemRecLogoBlob(TIngress(1u << 31)));
            }
        });
        for (const TString& fragment : interval.Fragments) {
            TEvLocalSyncData ev;
            ev.Data = fragment;
            if (appendix) {
                Measure(times.Prepare, [&] { ev.Prepare(vctx); });
                TSegment::TCompactionJob job;
                Measure(times.Apply, [&] {
                    segment->PutAppendix(std::move(ev.Prepared->LogoBlobs), lsn, lsn + ev.Prepared->Records - 1);
                    lsn += ev.Prepared->Records;
                    job = segment->Compact();
                });
                while (!job.Empty()) {
                    Measure(times.Merge, [&] { job.Work(); });
                    Measure(times.Apply, [&] { job = job.ApplyCompactionResult(); });
                }
            } else {
                Measure(times.Apply, [&] {
                    ev.CalculateSizesFromData();
                    NSyncLog::TFragmentReader(ev.Data).ForEach([&](const NSyncLog::TLogoBlobRec* rec) {
                        segment->Put(lsn++, TKeyLogoBlob(TLogoBlobID(rec->LogoBlobID(), 0)), TMemRecLogoBlob(rec->Ingress));
                    }, [](const auto*) {}, [](const auto*) {}, [](const auto*) {});
                });
            }
        }
    }
    res.IndexBytes = vctx->FreshIndex.GetCounter()->Val() - before;

    Measure(times.Scan, [&] {
        auto snapshot = segment->GetSnapshot();
        TFreshSegmentSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator it(hullCtx, &snapshot);
        TScanMerger merger;
        for (it.SeekToFirst(); it.Valid();) {
            const TKeyLogoBlob key = it.GetCurKey();
            it.PutToMergerAndAdvance(&merger);
            merger.Finish(key);
            ++res.Keys;
        }
        res.Hash = merger.Hash;
    });
    Measure(times.Destroy, [&] { segment.Reset(); });
    return res;
}

double Median(TVector<double> values) {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
}

void Benchmark(ui32 repeats) {
    TTestContexts contexts;
    Cout << "# median of " << repeats << " runs, ns per own put; group blobs per segment " << GroupBlobs << Endl;
    Cout << "group,blobs_per_sync,sync_per_own,index,sync,own,apply,prepare,merge,scan,destroy,skeleton,total,"
        "index_bytes_per_own" << Endl;
    for (const TGeometry& geometry : {TGeometry{"4+2", 8, 6}, TGeometry{"8+2", 12, 10}}) {
        for (const ui32 blobsPerSync : {16, 256, 4096}) {
            const TTrace trace = MakeTrace(*contexts.GetVCtx(), geometry, blobsPerSync);
            TVector<TResult> results[2][2];
            for (ui32 i = 0; i < repeats; ++i) { // interleaved, so that a noisy period affects all the variants
                for (const bool btree : {false, true}) {
                    for (const bool appendix : {false, true}) {
                        results[btree][appendix].push_back(Run(contexts, trace, btree, appendix));
                    }
                }
            }
            for (const bool btree : {false, true}) {
                for (const bool appendix : {false, true}) {
                    const auto& runs = results[btree][appendix];
                    const TResult& reference = results[0][0].front();
                    Y_ABORT_UNLESS(runs.front().Keys == reference.Keys && runs.front().Hash == reference.Hash,
                        "the variants must have the same contents");
                    const auto median = [&](auto&& get) {
                        TVector<double> values;
                        for (const TResult& run : runs) {
                            values.push_back(get(run.Times) / trace.OwnRecords);
                        }
                        return Prec(Median(std::move(values)), PREC_POINT_DIGITS, 0);
                    };
                    Cout << geometry.Name << ',' << blobsPerSync
                        << ',' << Prec(double(trace.SyncRecords) / trace.OwnRecords, PREC_POINT_DIGITS, 1)
                        << ',' << (btree ? "btree" : "skiplist") << ',' << (appendix ? "appendix" : "by_record")
                        << ',' << median([](const TTimes& t) { return t.Own; })
                        << ',' << median([](const TTimes& t) { return t.Apply; })
                        << ',' << median([](const TTimes& t) { return t.Prepare; })
                        << ',' << median([](const TTimes& t) { return t.Merge; })
                        << ',' << median([](const TTimes& t) { return t.Scan; })
                        << ',' << median([](const TTimes& t) { return t.Destroy; })
                        << ',' << median([](const TTimes& t) { return t.Skeleton(); })
                        << ',' << median([](const TTimes& t) { return t.Total(); })
                        << ',' << runs.front().IndexBytes / trace.OwnRecords << Endl;
                }
            }
        }
    }
}

} // namespace
} // namespace NKikimr

int main(int argc, char** argv) {
    const ui32 repeats = argc > 1 ? FromString<ui32>(argv[1]) : 9;
    Y_ABORT_UNLESS(repeats);
    NKikimr::Benchmark(repeats);
}
