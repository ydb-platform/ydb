#include "dirty_map.h"

#include "pbuffer_key_test_helpers.h"
#include "write_hosts_test_helpers.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/testlib/range_locker_access.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/random/fast.h>
#include <util/string/builder.h>

#include <array>
#include <memory>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t HostCount = DirectBlockGroupHostCount;
// A small vchunk makes the records overlap often.
constexpr ui16 BlockCount = 64;
constexpr ui16 MaxRangeLength = 8;
constexpr size_t MaxRecordCount = 40;
constexpr size_t TraceLength = 60;
// The runs are reproducible: a failure names its seed and step.
constexpr ui64 SeedCount = 300;
constexpr size_t StepCount = 3000;

// Drives a dirty map with random operations and checks what it hands out
// against a model of the DDisks:
// - a DDisk never has two pending Syncs over one block;
// - Syncs to a DDisk over one block are issued in ascending key order;
// - a Sync is issued only to a desired enabled DDisk, and not over a locked
//   DDisk range or a range that is being synchronized;
// - a range sync of a DDisk starts only when the DDisk has no pending Sync over
//   its range;
// - a DDisk that the dirty map reports as up to date over a range is not
//   offered for a read of the range while it has a pending Sync there.
// After every operation the dirty map checks its own invariants. In the end
// every blocker is released, and the map must flush and erase all records.
//
// The model tracks which Syncs are pending on each DDisk, not the data that
// the DDisk holds. With the first two checks a DDisk applies the Syncs over a
// block one at a time and in key order, so a late Sync cannot write an older
// record over a newer one. Which DDisks are up to date or outdated is taken
// from the dirty map. The vchunk tests compare the bytes on the DDisks.
class TFlushModel
{
    struct TPendingWrite
    {
        TPBufferKey Key;
        TBlockRange16 Range;
    };

    struct TFlushRequest
    {
        THostRoute Route;
        TVector<TPBufferSegment> Segments;
    };

    struct TEraseRequest
    {
        THostIndex Host = InvalidHostIndex;
        TVector<TPBufferKey> Keys;
    };

    struct TRangeSync
    {
        ui64 SyncId = 0;
        THostIndex Host = InvalidHostIndex;
        TBlockRange16 Range;
        bool Cancelled = false;
        bool Started = false;
        // The copier holds these while it copies the range.
        TVector<TRangeLock> DestinationLock;
        TVector<TReadRangeHint> SourceRead;

        [[nodiscard]] bool IsCopying() const
        {
            return !DestinationLock.empty();
        }
    };

    using TRangeSyncPtr = std::shared_ptr<TRangeSync>;

public:
    explicit TFlushModel(ui64 seed)
        : Seed(seed)
        , Rng(seed * 2654435761ULL + 1)
        , Config(TVChunkConfig::MakeDefault(
              0,   // vChunkIndex
              HostCount,
              DefaultPrimaryCount))
        , DirtyMap(std::make_shared<TBlocksDirtyMap>(
              CreateArenaAllocatorPool(),
              Config,
              true,   // isTouched
              TDirtyMapStateProto{},
              DefaultBlockSize,
              BlockCount))
    {
        for (auto& lsns: LastIssuedLsn) {
            lsns.fill(0);
        }
    }

    void Run(size_t stepCount)
    {
        for (Step = 0; Step < stepCount; ++Step) {
            DoRandomOperation();
            CheckState();
        }
        Drain();
    }

private:
    // Random operations

    void DoRandomOperation()
    {
        struct TOperation
        {
            ui64 Weight;
            void (TFlushModel::*Run)();
        };

        static const TOperation operations[] = {
            {20, &TFlushModel::RegisterWrite},
            {18, &TFlushModel::FinishWrite},
            {14, &TFlushModel::MakeFlushRequests},
            {16, &TFlushModel::FinishFlushRequest},
            {8, &TFlushModel::MakeEraseRequests},
            {8, &TFlushModel::FinishEraseRequest},
            {4, &TFlushModel::Persist},
            {4, &TFlushModel::StartRead},
            {4, &TFlushModel::FinishRead},
            {4, &TFlushModel::BeginRangeSync},
            {4, &TFlushModel::StartCopyRange},
            {4, &TFlushModel::EndRangeSync},
            {2, &TFlushModel::DisableHost},
            {3, &TFlushModel::EnableHost},
            {1, &TFlushModel::PromoteHost},
            {1, &TFlushModel::DemoteHost},
        };

        ui64 totalWeight = 0;
        for (const auto& operation: operations) {
            totalWeight += operation.Weight;
        }
        ui64 point = Rng.Uniform(totalWeight);
        for (const auto& operation: operations) {
            if (point < operation.Weight) {
                (this->*operation.Run)();
                return;
            }
            point -= operation.Weight;
        }
    }

    void RegisterWrite()
    {
        if (DirtyMap->GetInflightCount() >= MaxRecordCount) {
            return;
        }
        const TPendingWrite write{
            .Key = MakeKey(++LsnGenerator),
            .Range = RandomRange()};
        Trace(
            TStringBuilder()
            << "register write " << write.Key.Print() << write.Range.Print());
        DirtyMap->RegisterInflightWrite(write.Key, write.Range);
        PendingWrites.push_back(write);
    }

    void FinishWrite()
    {
        if (PendingWrites.empty()) {
            return;
        }
        // One write in twenty gets no quorum and is forgotten.
        FinishWriteAt(Rng.Uniform(PendingWrites.size()), Rng.Uniform(20) != 0);
    }

    void FinishWriteAt(size_t index, bool quorum)
    {
        const auto write = PendingWrites[index];
        PendingWrites.erase(PendingWrites.begin() + index);

        // The PBuffers of three to five random hosts get the write.
        TVector<THostIndex> hosts;
        for (THostIndex host = 0; host < HostCount; ++host) {
            hosts.push_back(host);
        }
        for (size_t i = hosts.size(); i > 1; --i) {
            std::swap(hosts[i - 1], hosts[Rng.Uniform(i)]);
        }
        const size_t requestedCount =
            QuorumDirectBlockGroupHostCount +
            Rng.Uniform(HostCount - QuorumDirectBlockGroupHostCount + 1);
        const size_t withCopyCount =
            quorum
                ? QuorumDirectBlockGroupHostCount +
                      Rng.Uniform(
                          requestedCount - QuorumDirectBlockGroupHostCount + 1)
                : Rng.Uniform(QuorumDirectBlockGroupHostCount);
        THostMask requested;
        THostMask withCopy;
        for (size_t i = 0; i < requestedCount; ++i) {
            requested.Set(hosts[i]);
            if (i < withCopyCount) {
                withCopy.Set(hosts[i]);
            }
        }

        Trace(
            TStringBuilder()
            << "finish write " << write.Key.Print() << " requested "
            << requested.Print() << " with copy " << withCopy.Print());
        DirtyMap->WriteFinished(
            write.Key,
            write.Range,
            MakeAnsweredHosts(requested, withCopy));
    }

    void MakeFlushRequests()
    {
        auto hints = DirtyMap->MakeFlushHint(1);
        for (auto& [route, hint]: hints.TakeAllHints()) {
            const THostIndex destination = route.DestinationHostIndex;
            for (const auto& segment: hint.Segments) {
                Trace(
                    TStringBuilder()
                    << "sync " << segment.PBufferKey.Print()
                    << segment.Range.Print() << " " << route.DebugPrint());
                CheckIssuedSync(destination, segment);
                PendingSyncs[destination].push_back(segment);
                for (ui32 block = segment.Range.Start;
                     block <= segment.Range.End;
                     ++block)
                {
                    LastIssuedLsn[destination][block] = segment.PBufferKey.Lsn;
                }
            }
            FlushRequests.push_back(
                {.Route = route, .Segments = std::move(hint.Segments)});
        }
    }

    void CheckIssuedSync(THostIndex destination, const TPBufferSegment& segment)
    {
        const auto range = segment.Range;

        if (!Config.GetEnabledDDisks().Get(destination)) {
            Fail("a Sync is issued to a DDisk that is disabled or not desired");
        }
        if (HasPendingSync(destination, range)) {
            Fail("a Sync is issued over a pending Sync to the same DDisk");
        }
        for (ui32 block = range.Start; block <= range.End; ++block) {
            if (LastIssuedLsn[destination][block] > segment.PBufferKey.Lsn) {
                Fail("a Sync is issued after a Sync of a newer record");
            }
        }
        for (const auto& sync: RangeSyncs) {
            if (sync->Range.Overlaps(range)) {
                Fail(
                    "a Sync is issued over a range that is being synchronized");
            }
            for (const auto& hint: sync->SourceRead) {
                CheckNotLocked(hint, range);
            }
        }
        for (const auto& read: Reads) {
            for (const auto& hint: read) {
                CheckNotLocked(hint, range);
            }
        }
    }

    void CheckNotLocked(const TReadRangeHint& hint, TBlockRange16 range)
    {
        if (hint.PBufferKey.Lsn == 0 && hint.VChunkRange.Overlaps(range)) {
            Fail("a Sync is issued over a locked DDisk range");
        }
    }

    void FinishFlushRequest()
    {
        if (FlushRequests.empty()) {
            return;
        }
        FinishFlushRequestAt(Rng.Uniform(FlushRequests.size()), true);
    }

    void FinishFlushRequestAt(size_t index, bool mayFail)
    {
        const auto request = std::move(FlushRequests[index]);
        FlushRequests.erase(FlushRequests.begin() + index);

        const THostIndex destination = request.Route.DestinationHostIndex;
        TVector<TPBufferKey> flushOk;
        TVector<TPBufferKey> flushFailed;
        for (const auto& segment: request.Segments) {
            // The Sync is not pending any more when the dirty map starts the
            // range syncs it held back.
            EraseIf(
                PendingSyncs[destination],
                [&](const TPBufferSegment& pending)
                { return pending.PBufferKey == segment.PBufferKey; });
            if (mayFail && Rng.Uniform(5) == 0) {
                flushFailed.push_back(segment.PBufferKey);
            } else {
                flushOk.push_back(segment.PBufferKey);
            }
        }

        Trace(
            TStringBuilder()
            << "finish sync " << request.Route.DebugPrint() << " ok "
            << flushOk.size() << " failed " << flushFailed.size());
        DirtyMap->FlushFinished(request.Route, flushOk, flushFailed);
    }

    void MakeEraseRequests()
    {
        auto hints = DirtyMap->MakeEraseHint(1);
        for (auto& [host, hint]: hints.TakeAllHints()) {
            Trace(
                TStringBuilder() << "erase " << hint.Segments.size()
                                 << " records on " << PrintHostIndex(host));
            EraseRequests.push_back(
                {.Host = host, .Keys = MakePBufferKeys(hint.Segments)});
        }
    }

    void FinishEraseRequest()
    {
        if (EraseRequests.empty()) {
            return;
        }
        FinishEraseRequestAt(Rng.Uniform(EraseRequests.size()), true);
    }

    void FinishEraseRequestAt(size_t index, bool mayFail)
    {
        const auto request = std::move(EraseRequests[index]);
        EraseRequests.erase(EraseRequests.begin() + index);

        TVector<TPBufferKey> eraseOk;
        TVector<TPBufferKey> eraseFailed;
        for (const auto key: request.Keys) {
            if (mayFail && Rng.Uniform(10) == 0) {
                eraseFailed.push_back(key);
            } else {
                eraseOk.push_back(key);
            }
        }

        Trace(
            TStringBuilder()
            << "finish erase on " << PrintHostIndex(request.Host) << " ok "
            << eraseOk.size() << " failed " << eraseFailed.size());
        DirtyMap->EraseFinished(request.Host, eraseOk, eraseFailed);
    }

    void Persist()
    {
        Trace("persist");
        DirtyMap->StatePersisted(
            DirtyMap->GetCurrentGeneration(),
            DirtyMap->GetTargetRestoreBarrier());
    }

    void StartRead()
    {
        const auto range = RandomRange();
        auto hint = DirtyMap->MakeReadHint(range);
        if (hint.RangeHints.empty()) {
            return;
        }
        Trace(TStringBuilder() << "read " << range.Print());
        ArmReadHints(hint.RangeHints);
        Reads.push_back(std::move(hint.RangeHints));
    }

    void ArmReadHints(TVector<TReadRangeHint>& hints)
    {
        for (auto& hint: hints) {
            hint.Lock.Arm();
            if (hint.PBufferKey.Lsn != 0) {
                continue;
            }
            for (THostIndex host = 0; host < HostCount; ++host) {
                if (hint.HostMask.Get(host) &&
                    IsUpToDate(host, hint.VChunkRange) &&
                    HasPendingSync(host, hint.VChunkRange))
                {
                    Fail("a DDisk with a pending Sync is offered for a read");
                }
            }
        }
    }

    // Tells what the dirty map reports. When no DDisk is up to date over a
    // range, the dirty map offers the others for a read of it. The model does
    // not judge that choice.
    [[nodiscard]] bool IsUpToDate(THostIndex host, TBlockRange16 range) const
    {
        if (!Config.GetEnabledDDisks().Get(host)) {
            return false;
        }
        const auto freshRange = DirtyMap->GetFreshRange(host);
        return !freshRange || range.End < freshRange->Start;
    }

    void FinishRead()
    {
        if (Reads.empty()) {
            return;
        }
        Trace("finish read");
        Reads.erase(Reads.begin() + Rng.Uniform(Reads.size()));
    }

    void BeginRangeSync()
    {
        BeginRangeSyncOf(static_cast<THostIndex>(Rng.Uniform(HostCount)));
    }

    // Does what the copier of the DDisk does to start copying its next range.
    bool BeginRangeSyncOf(THostIndex host)
    {
        if (!Config.GetEnabledDDisks().Get(host) || FindRangeSync(host)) {
            return false;
        }
        const auto freshRange = DirtyMap->GetFreshRange(host);
        if (!freshRange) {
            return false;
        }

        auto sync = std::make_shared<TRangeSync>();
        sync->Host = host;
        sync->Range = TBlockRange16::WithLength(
            freshRange->Start,
            Min<ui16>(freshRange->Size(), 2 * MaxRangeLength));
        Trace(
            TStringBuilder() << "begin range sync " << sync->Range.Print()
                             << " of " << PrintHostIndex(host));
        RangeSyncs.push_back(sync);

        auto hint = DirtyMap->BeginRangeSync(host, sync->Range);
        sync->SyncId = hint.SyncId;
        hint.ReadyToStart.Subscribe(
            [this, sync](const NThreading::TFuture<void>& f)
            {
                Y_UNUSED(f);
                if (sync->Cancelled) {
                    return;
                }
                sync->Started = true;
                if (HasPendingSync(sync->Host, sync->Range)) {
                    Fail(
                        "a range sync starts over a pending Sync to its DDisk");
                }
            });
        return true;
    }

    void StartCopyRange()
    {
        if (RangeSyncs.empty()) {
            return;
        }
        StartCopyRangeOf(*RangeSyncs[Rng.Uniform(RangeSyncs.size())]);
    }

    bool StartCopyRangeOf(TRangeSync& sync)
    {
        if (!sync.Started || sync.IsCopying()) {
            return false;
        }
        Trace(
            TStringBuilder() << "copy range " << sync.Range.Print() << " of "
                             << PrintHostIndex(sync.Host));
        sync.DestinationLock.push_back(TRangeLockAccess::Make(
            DirtyMap,
            sync.Range,
            THostMask::MakeOne(sync.Host)));
        sync.DestinationLock.back().Arm();

        auto hint = DirtyMap->MakeReadHint(sync.Range);
        ArmReadHints(hint.RangeHints);
        sync.SourceRead = std::move(hint.RangeHints);
        return true;
    }

    void EndRangeSync()
    {
        if (RangeSyncs.empty()) {
            return;
        }
        const size_t index = Rng.Uniform(RangeSyncs.size());
        if (RangeSyncs[index]->IsCopying()) {
            EndRangeSyncAt(index, Rng.Uniform(5) != 0);
        }
    }

    void EndRangeSyncAt(size_t index, bool success)
    {
        const auto sync = RangeSyncs[index];
        RangeSyncs.erase(RangeSyncs.begin() + index);

        Trace(
            TStringBuilder()
            << "end range sync " << sync->Range.Print() << " of "
            << PrintHostIndex(sync->Host) << (success ? " ok" : " failed"));
        DirtyMap->EndRangeSync(sync->SyncId, success);
        sync->SourceRead.clear();
        sync->DestinationLock.clear();
    }

    void DisableHost()
    {
        const auto host = static_cast<THostIndex>(Rng.Uniform(HostCount));
        if (Config.GetDisabledHosts().Get(host)) {
            return;
        }
        Config.DisableHost(host);
        UpdateConfig(TStringBuilder() << "disable " << PrintHostIndex(host));
    }

    void EnableHost()
    {
        const auto host = static_cast<THostIndex>(Rng.Uniform(HostCount));
        if (!Config.GetDisabledHosts().Get(host)) {
            return;
        }
        Config.EnableHost(host);
        UpdateConfig(TStringBuilder() << "enable " << PrintHostIndex(host));
    }

    void PromoteHost()
    {
        const auto host = static_cast<THostIndex>(Rng.Uniform(HostCount));
        if (Config.GetDDisks().Get(host) || Config.GetDisabledHosts().Get(host))
        {
            return;
        }
        Config.PromoteHost(host);
        UpdateConfig(TStringBuilder() << "promote " << PrintHostIndex(host));
    }

    // A DDisk is demoted only when a quorum of healthy DDisks remains.
    void DemoteHost()
    {
        const auto host = static_cast<THostIndex>(Rng.Uniform(HostCount));
        if (!Config.GetDDisks().Get(host)) {
            return;
        }
        const auto healthy = Config.GetEnabledDDisks()
                                 .Exclude(DirtyMap->GetOutdatedDDisks())
                                 .Exclude(THostMask::MakeOne(host));
        if (healthy.Count() < QuorumDirectBlockGroupHostCount) {
            return;
        }
        const TString error = Config.DemoteHost(host);
        UNIT_ASSERT_VALUES_EQUAL("", error);
        UpdateConfig(TStringBuilder() << "demote " << PrintHostIndex(host));
    }

    void UpdateConfig(const TString& operation)
    {
        Trace(operation);
        DirtyMap->UpdateConfig(Config, true);

        // The vchunk removes the copier of a DDisk that is disabled or has
        // nothing left to copy.
        for (THostIndex host = 0; host < HostCount; ++host) {
            const bool needCopier = DirtyMap->GetFreshRange(host) &&
                                    !Config.GetDisabledHosts().Get(host);
            if (needCopier) {
                continue;
            }
            EraseIf(
                RangeSyncs,
                [&](const TRangeSyncPtr& sync)
                {
                    if (sync->Host != host) {
                        return false;
                    }
                    sync->Cancelled = true;
                    sync->SourceRead.clear();
                    sync->DestinationLock.clear();
                    return true;
                });
            DirtyMap->ClearRangeSyncs(host);
        }
    }

    // The end of the run

    void Drain()
    {
        Trace("drain");

        while (!PendingWrites.empty()) {
            FinishWriteAt(0, true);
        }
        Reads.clear();
        for (THostIndex host = 0; host < HostCount; ++host) {
            Config.EnableHost(host);
        }
        UpdateConfig("enable all hosts");
        CheckState();

        // Each pass completes what is pending and starts what is ready.
        for (size_t pass = 0; pass < 1000; ++pass) {
            bool progress = false;

            while (!FlushRequests.empty()) {
                FinishFlushRequestAt(0, false);
                progress = true;
            }
            MakeFlushRequests();
            progress |= !FlushRequests.empty();

            for (THostIndex host = 0; host < HostCount; ++host) {
                progress |= BeginRangeSyncOf(host);
            }
            for (size_t i = RangeSyncs.size(); i > 0; --i) {
                if (RangeSyncs[i - 1]->IsCopying()) {
                    EndRangeSyncAt(i - 1, true);
                    progress = true;
                } else {
                    progress |= StartCopyRangeOf(*RangeSyncs[i - 1]);
                }
            }

            while (!EraseRequests.empty()) {
                FinishEraseRequestAt(0, false);
                progress = true;
            }
            MakeEraseRequests();
            progress |= !EraseRequests.empty();

            if (DirtyMap->NeedPersist()) {
                Persist();
                progress = true;
            }

            CheckState();
            if (!progress) {
                break;
            }
        }

        if (DirtyMap->GetInflightCount() != 0) {
            Fail("records are left after every blocker is released");
        }
        if (!DirtyMap->GetOutdatedDDisks().Empty()) {
            Fail("a DDisk is not synchronized after every blocker is released");
        }
        if (DirtyMap->NeedFlush() || DirtyMap->NeedErase()) {
            Fail("work is queued after every record is erased");
        }
        CheckState();
    }

    // Helpers

    [[nodiscard]] TBlockRange16 RandomRange()
    {
        const auto length = static_cast<ui16>(1 + Rng.Uniform(MaxRangeLength));
        const auto start =
            static_cast<ui16>(Rng.Uniform(BlockCount - length + 1));
        return TBlockRange16::WithLength(start, length);
    }

    [[nodiscard]] bool HasPendingSync(
        THostIndex host,
        TBlockRange16 range) const
    {
        return AnyOf(
            PendingSyncs[host],
            [&](const TPBufferSegment& pending)
            { return pending.Range.Overlaps(range); });
    }

    [[nodiscard]] TRangeSync* FindRangeSync(THostIndex host) const
    {
        for (const auto& sync: RangeSyncs) {
            if (sync->Host == host) {
                return sync.get();
            }
        }
        return nullptr;
    }

    void Trace(const TString& operation)
    {
        Operations.push_back(operation);
        if (Operations.size() > TraceLength) {
            Operations.pop_front();
        }
    }

    void Fail(TStringBuf failure)
    {
        if (!Failure) {
            Failure = failure;
        }
    }

    // Called between operations: a failure found inside a callback of the
    // dirty map must not unwind through the dirty map.
    void CheckState()
    {
        if (!Failure) {
            Failure = DirtyMap->CheckInvariantsDebugOnly();
        }
        size_t busyDDiskCount = 0;
        for (const auto& pending: PendingSyncs) {
            busyDDiskCount += pending.empty() ? 0 : 1;
        }
        if (!Failure && busyDDiskCount !=
                            DirtyMap->GetFlushTransportRegistryCountDebugOnly())
        {
            Failure = "the dirty map and the model disagree on pending Syncs";
        }
        if (!Failure) {
            return;
        }

        TStringBuilder message;
        message << Failure << "\nseed " << Seed << ", step " << Step
                << ", config " << Config.DebugPrint() << "\nrecords:\n"
                << DirtyMap->DebugPrintPBuffers()
                << "queued for flush: " << DirtyMap->DebugPrintReadyToFlush()
                << "\nqueued for erase: " << DirtyMap->DebugPrintReadyToErase()
                << "\nDDisks: " << DirtyMap->DebugPrintDDiskState()
                << "\nrange syncs: " << DirtyMap->DebugPrintInflightSync()
                << "\npending Syncs:";
        for (THostIndex host = 0; host < HostCount; ++host) {
            for (const auto& pending: PendingSyncs[host]) {
                message << " " << PrintHostIndex(host) << ":"
                        << pending.PBufferKey.Print() << pending.Range.Print();
            }
        }
        message << "\nlast operations:\n";
        for (const auto& operation: Operations) {
            message << "  " << operation << "\n";
        }
        UNIT_FAIL(message);
    }

    const ui64 Seed;
    TFastRng64 Rng;
    TVChunkConfig Config;
    std::shared_ptr<TBlocksDirtyMap> DirtyMap;

    size_t Step = 0;
    ui64 LsnGenerator = 0;
    TString Failure;
    TDeque<TString> Operations;

    TVector<TPendingWrite> PendingWrites;
    TVector<TFlushRequest> FlushRequests;
    TVector<TEraseRequest> EraseRequests;
    TVector<TVector<TReadRangeHint>> Reads;
    TVector<TRangeSyncPtr> RangeSyncs;

    // The model of the DDisks: the Syncs each DDisk may still apply, and the
    // newest record issued to it over each block.
    std::array<TVector<TPBufferSegment>, HostCount> PendingSyncs;
    std::array<std::array<ui64, BlockCount>, HostCount> LastIssuedLsn;
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDirtyMapModelTest)
{
    Y_UNIT_TEST(ShouldKeepFlushInvariantsUnderRandomOperations)
    {
        for (ui64 seed = 0; seed < SeedCount; ++seed) {
            TFlushModel model(seed);
            model.Run(StepCount);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
