#include "dirty_map.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range/block_range_algorithms.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/algorithm.h>
#include <util/generic/map.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <cstddef>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

TBlocksDirtyMap::TBlocksDirtyMap(
    TArenaAllocatorPoolPtr arenaAllocatorPool,
    const TVChunkConfig& vChunkConfig,
    bool isTouched,
    const TDirtyMapStateProto& state,
    ui32 blockSize,
    ui16 blockCount)
    : ArenaAllocatorPool(std::move(arenaAllocatorPool))
    , ArenaAllocator(ArenaAllocatorPool->GetAllocator())
    , BlockSize(blockSize)
    , BlockCount(blockCount)
    , DesiredDDisks(vChunkConfig.GetDDisks())
    , Inflight(ArenaAllocatorPool.get())
    , PBufferCounters(vChunkConfig.GetHostCount())
{
    Y_ABORT_UNLESS(ArenaAllocator);
    DDiskStates.reserve(vChunkConfig.GetHostCount());
    while (DDiskStates.size() < vChunkConfig.GetHostCount()) {
        DDiskStates.emplace_back(ArenaAllocator, blockCount);
    }

    InflightFlushTransports.resize(vChunkConfig.GetHostCount());

    for (THostIndex host: DesiredDDisks) {
        DDiskStates[host].Init(this, BlockCount, BlockCount);
    }
    UpdateConfig(vChunkConfig, isTouched);

    size_t ddisk = 0;   // TODO (drbasic). Reliable ddisk matching.
    for (const auto& ddiskState: state.GetDDiskStates()) {
        DDiskStates[ddisk].Load(ddiskState);
        ++ddisk;
    }

    RestoreBarrier = TPBufferKey{
        .Generation = state.GetRestoreBarrier().GetGeneration(),
        .Lsn = state.GetRestoreBarrier().GetLsn()};
    TargetRestoreBarrier = RestoreBarrier;
}

TBlocksDirtyMap::~TBlocksDirtyMap()
{
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
        {
            item.Value.Detach();

            return TInflightMap::EEnumerateContinuation::Continue;
        });
}

void TBlocksDirtyMap::UpdateConfig(
    const TVChunkConfig& vChunkConfig,
    bool isTouched)
{
    ResizeHosts(vChunkConfig.GetHostCount());

    const THostMask added = vChunkConfig.GetDDisks().Exclude(DesiredDDisks);
    const THostMask removed = DesiredDDisks.Exclude(vChunkConfig.GetDDisks());

    DesiredDDisks = vChunkConfig.GetDDisks();
    DisabledHosts = vChunkConfig.GetDisabledHosts();

    // A new DDisk in a touched vchunk needs a full copy. An untouched vchunk
    // has no data, so its DDisk starts full.
    for (auto indx: added) {
        DDiskStates[indx].Init(this, BlockCount, isTouched ? 0 : BlockCount);
    }

    for (THostIndex h = 0; h < GetHostCount(); ++h) {
        const bool isDDiskDisabled =
            DisabledHosts.Get(h) && DesiredDDisks.Get(h);
        if (removed.Get(h)) {
            DDiskStates[h].SwitchOffline();
        } else if (isDDiskDisabled) {
            DDiskStates[h].StartLagging();
        } else {
            DDiskStates[h].StopLagging();
        }
    }

    // The records drop their flush requests to these DDisks below.
    OrphanFlushTransports();

    TVector<TPBufferKey> erased;
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
        {
            TInflightInfo& inflightItem = item.Value;
            inflightItem.UpdateHosts(added, removed, DisabledHosts);
            if (inflightItem.GetState() ==
                    TInflightInfo::EState::PBufferErased ||
                MaybeCoverByRestoreBarrier(item.Key, inflightItem))
            {
                erased.push_back(item.Key);
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    for (auto pBufferKey: erased) {
        Inflight.RemoveRange(pBufferKey);
        ReadyToErase.erase(pBufferKey);
        ReadyToFlush.erase(pBufferKey);
    }

    MaybeAdvanceRestoreBarrier();
}

void TBlocksDirtyMap::RestorePBuffer(
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    THostIndex host)
{
    Y_ABORT_UNLESS(host < PBufferCounters.size());

    if (pBufferKey <= RestoreBarrier) {
        // The copy under the persisted restore barrier is garbage.
        return;
    }

    if (auto item = Inflight.GetValue(pBufferKey)) {
        Y_ABORT_UNLESS(item->Range == range);

        auto& inflight = item->Value;
        inflight.RestorePBuffer(host);
        return;
    }

    Inflight.AddRange(
        pBufferKey,
        range,
        TInflightInfo(this, DesiredDDisks, DisabledHosts));
    auto item = Inflight.GetValue(pBufferKey);
    Y_ABORT_UNLESS(item);
    auto& inflight = item->Value;
    inflight.RestorePBuffer(host);
}

// Create multiple readRangeHints for specified range with possible overlapping
// with inflight requests
TReadHint TBlocksDirtyMap::MakeReadHint(TBlockRange16 range)
{
    ++Stats.ReadRequestCount;
    TReadHint result;
    if (!Inflight.HasOverlaps(range)) {   // read from ddisk
        ++Stats.ReadFromDDiskCount;
        result.RangeHints.push_back(MakeReadRangeHint({}, {}, range, 0));
        return result;
    }

    bool shouldWaitQuorum = false;
    // Greatest TPBufferKey wins an overlap (lexicographic order matches real
    // time). A default key is a hole and is read from DDisk.
    TStackVec<TWeightedRange> ranges;
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& item)
        {
            const auto readSource = item.Value.ReadMask();
            if (readSource.Empty()) {
                shouldWaitQuorum = true;
                result.WaitReady = item.Value.GetQuorumReadyFuture();
                result.RangeHints.clear();
                return TInflightMap::EEnumerateContinuation::Stop;
            }

            if (!readSource.OnlyDDisk()) {
                ranges.push_back({.Key = item.Key, .Range = item.Range});
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });
    if (shouldWaitQuorum) {
        return result;
    }

    auto nonOverlappingRanges =
        SplitOnNonOverlappingContinuousRanges(range, ranges);
    result.RangeHints.reserve(nonOverlappingRanges.size());

    ui16 offsetBlocks{};
    for (auto& nonOverlappingRange: nonOverlappingRanges) {
        if (nonOverlappingRange.Key == TPBufferKey{}) {
            auto hint = MakeReadRangeHint(
                {},
                {},
                nonOverlappingRange.Range,
                offsetBlocks);
            result.RangeHints.push_back(std::move(hint));
        } else {
            auto item = Inflight.GetValue(nonOverlappingRange.Key);
            Y_ABORT_UNLESS(item);
            const auto readMask = item->Value.ReadMask();
            Y_DEBUG_ABORT_UNLESS(!readMask.Empty());

            auto hint = MakeReadRangeHint(
                readMask.Mask,
                nonOverlappingRange.Key,
                nonOverlappingRange.Range,
                offsetBlocks);
            result.RangeHints.push_back(std::move(hint));
        }

        offsetBlocks += nonOverlappingRange.Range.Size();
    }

    for (const auto& hint: result.RangeHints) {
        if (hint.PBufferKey.Lsn == 0) {
            ++Stats.ReadFromDDiskCount;
        } else {
            ++Stats.ReadFromPBufferCount;
        }
    }

    return result;
}

TFlushHints TBlocksDirtyMap::MakeFlushHint(size_t batchSize)
{
    TFlushHints result;

    if (ReadyToFlush.size() < batchSize) {
        return result;
    }

    if (DesiredDDisks.Exclude(DisabledHosts).Count() <
        QuorumDirectBlockGroupHostCount)
    {
        // We can't make a flush while DDisk quorum is unavailable. Will wait
        // until it becomes available.
        return result;
    }

    TPBufferKeySet readyToFlush{ArenaAllocatorPool.get()};
    readyToFlush.swap(ReadyToFlush);

    for (TPBufferKey pBufferKey: readyToFlush) {
        auto item = Inflight.GetValue(pBufferKey);
        Y_ABORT_UNLESS(item);
        auto& val = item->Value;

        if (InflightDDiskReads.HasOverlaps(item->Range)) {
            // Can't flush to DDisk during reading from overlapped range.
            ReadyToFlush.insert(pBufferKey);
            continue;
        }

        if (InflightDDiskSyncMap.HasOverlaps(item->Range)) {
            // Can't flush to DDisk during sync of overlapped range.
            ReadyToFlush.insert(pBufferKey);
            continue;
        }

        if (HasOlderUnflushedOverlap(pBufferKey, item->Range)) {
            // If overlapping records with different TPBufferKey are
            // queued for flush, they must be flushed in ascending
            // order.
            ReadyToFlush.insert(pBufferKey);
            continue;
        }

        for (THostIndex destination: DesiredDDisks.Exclude(DisabledHosts)) {
            if (HasInflightFlush(destination, item->Range)) {
                // A Sync over the range may still be applied by the DDisk.
                // The record is queued again when that Sync completes.
                continue;
            }
            const THostIndex source = val.RequestFlush(destination);
            if (source != InvalidHostIndex) {
                result.AddHint(source, destination, item->Key, item->Range);
                auto& transports = InflightFlushTransports[destination];
                if (!transports) {
                    transports = std::make_unique<TInflightFlushTransportMap>();
                }
                const bool added = transports->AddRange(item->Key, item->Range);
                Y_ABORT_UNLESS(added);
            }
        }
    }

    return result;
}

TEraseHints TBlocksDirtyMap::MakeEraseHint(size_t batchSize)
{
    TEraseHints result;

    if (ReadyToErase.size() < batchSize) {
        return result;
    }

    TPBufferKeySet readyToErase{ArenaAllocatorPool.get()};
    readyToErase.swap(ReadyToErase);

    for (TPBufferKey pBufferKey: readyToErase) {
        auto item = Inflight.GetValue(pBufferKey);
        Y_ABORT_UNLESS(item);

        auto& val = item->Value;

        if (HasOlderOverlap(pBufferKey, item->Range)) {
            // Overlapping records are erased in ascending order, one at a
            // time. Otherwise the older record may survive on a PBuffer after
            // the newer one is erased everywhere, and after a restart it is
            // restored and flushed over the newer data.
            ReadyToErase.insert(pBufferKey);
            continue;
        }

        if (!CheckEraseAbility(item->Range, val)) {
            ReadyToErase.insert(pBufferKey);
            continue;
        }

        for (THostIndex host: val.GetEraseNeeded()) {
            val.RequestErase(host);
            result.AddHint(host, item->Key);
        }
    }

    MaybeAdvanceRestoreBarrier();

    return result;
}

TEraseHints TBlocksDirtyMap::MakeEraseBelatedHint()
{
    TEraseHints result;

    TInfoEraseBelatedSet readyToEraseBelated{ArenaAllocatorPool.get()};
    readyToEraseBelated.swap(ReadyToEraseBelated);
    for (const auto& item: readyToEraseBelated) {
        auto hostMask = item.Hosts;
        for (auto host: hostMask) {
            result.AddHint(host, item.PBufferKey);
        }
    }

    return result;
}

void TBlocksDirtyMap::RegisterInflightWrite(
    TPBufferKey pBufferKey,
    TBlockRange16 range)
{
    const bool inserted = Inflight.AddRange(
        pBufferKey,
        range,
        TInflightInfo(this, DesiredDDisks, DisabledHosts));
    Y_ABORT_UNLESS(inserted);
}

void TBlocksDirtyMap::WriteFinished(
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    TWriteHostsState hosts)
{
    // Every write is pre-registered as pending at generation time (see
    // RegisterInflightWrite), so the entry always exists here.
    auto item = Inflight.GetValue(pBufferKey);
    Y_ABORT_UNLESS(item);
    Y_ABORT_UNLESS(item->Range == range);

    auto& inflightItem = item->Value;

    if (hosts.WithCopy.Count() < QuorumDirectBlockGroupHostCount) {
        // The write request did not reach the quorum. We responded to the
        // client with an error. The written PBuffers will be cleared through a
        // barrier garbage collection later. For now, we will forget about this
        // request as if it never existed.
        RemovePBuffer(pBufferKey);
        MaybeAdvanceRestoreBarrier();
        return;
    }

    inflightItem.OnWritten(hosts);
}

void TBlocksDirtyMap::FlushFinished(
    THostRoute route,
    const TVector<TPBufferKey>& flushOk,
    const TVector<TPBufferKey>& flushFailed)
{
    if (route.SourceHostIndex != route.DestinationHostIndex) {
        ++Stats.CrossNodeFlushCount;
    } else {
        ++Stats.InNodeFlushCount;
    }

    const THostIndex destination = route.DestinationHostIndex;
    Y_ABORT_UNLESS(destination < InflightFlushTransports.size());
    auto& transports = InflightFlushTransports[destination];

    // Retires the Sync of the record and returns the record if the response
    // belongs to the record's current request.
    TVector<TBlockRange16> finishedRanges;
    auto finish = [&](TPBufferKey pBufferKey) -> TInflightInfo*
    {
        if (!transports) {
            // A duplicate or an unknown response.
            return nullptr;
        }
        auto transport = transports->ExtractRange(pBufferKey);
        if (!transport) {
            // A duplicate or an unknown response.
            return nullptr;
        }
        finishedRanges.push_back(transport->Range);
        if (transport->Value.Orphaned) {
            return nullptr;
        }

        auto item = Inflight.GetValue(pBufferKey);
        Y_DEBUG_ABORT_UNLESS(item);
        if (!item) {
            return nullptr;
        }
        auto& inflight = item->Value;
        const bool requested =
            inflight.GetState() == TInflightInfo::EState::PBufferFlushing &&
            inflight.GetInflightFlushes().Get(destination);
        Y_DEBUG_ABORT_UNLESS(requested);
        return requested ? &inflight : nullptr;
    };

    for (TPBufferKey pBufferKey: flushOk) {
        if (auto* inflight = finish(pBufferKey)) {
            inflight->ConfirmFlush(destination);
        }
    }

    for (TPBufferKey pBufferKey: flushFailed) {
        if (auto* inflight = finish(pBufferKey)) {
            inflight->FlushFailed(destination);
        }
    }

    if (transports && transports->Empty()) {
        transports.reset();
    }

    for (const auto range: finishedRanges) {
        OnFlushTransportFinished(destination, range);
    }

    MaybeAdvanceRestoreBarrier();
}

void TBlocksDirtyMap::EraseFinished(
    THostIndex host,
    const TVector<TPBufferKey>& eraseOk,
    const TVector<TPBufferKey>& eraseFailed)
{
    for (TPBufferKey pBufferKey: eraseOk) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The record already left the inflight map: deleted when the host
            // was disabled, or this is a belated ack (for example a duplicate
            // response after a retry). Nothing to do.
            continue;
        }
        auto& inflight = item->Value;
        inflight.ConfirmErase(host);
        if (inflight.GetState() == TInflightInfo::EState::PBufferErased ||
            MaybeCoverByRestoreBarrier(pBufferKey, inflight))
        {
            ReadyToErase.erase(pBufferKey);
            RemovePBuffer(pBufferKey);
        }
    }

    for (TPBufferKey pBufferKey: eraseFailed) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The record already left the inflight map: deleted when the host
            // was disabled, or this is a belated failure. Nothing to track
            // anymore.
            continue;
        }
        auto& inflight = item->Value;

        inflight.EraseFailed(host);
    }

    MaybeAdvanceRestoreBarrier();
}

void TBlocksDirtyMap::OnBelatedWrite(
    TPBufferKey pBufferKey,
    TWriteHostsState hosts)
{
    if (auto item = Inflight.GetValue(pBufferKey)) {
        item->Value.OnBelatedWrite(hosts);
        return;
    }

    // Only a confirmed copy of an untracked record is erased by address.
    if (!hosts.Confirmed.Empty()) {
        ReadyToEraseBelated.emplace(TInfoEraseBelated{
            .PBufferKey = pBufferKey,
            .Hosts = hosts.Confirmed});
        NotifyWorkQueued();
    }
}

void TBlocksDirtyMap::SetReadablePrefixDebugOnly(
    THostIndex host,
    ui64 bytesOffset)
{
    Y_ABORT_UNLESS(bytesOffset / BlockSize < Max<ui16>());

    DDiskStates[host].SetReadablePrefixDebugOnly(
        IntegerCast<ui16>(bytesOffset / BlockSize));
}

std::optional<TBlockRange16> TBlocksDirtyMap::GetFreshRange(
    THostIndex host) const
{
    return DDiskStates[host].GetFreshRange();
}

THostMask TBlocksDirtyMap::GetOutdatedDDisks() const
{
    THostMask result;
    for (THostIndex host: DesiredDDisks) {
        if (DDiskStates[host].GetState() == TDDiskState::EState::Fresh) {
            result.Set(host);
        }
    }
    return result;
}

TSyncHint TBlocksDirtyMap::BeginRangeSync(THostIndex host, TBlockRange16 range)
{
    TInflightDDiskSync inflightSync{.DestinationHost = host};

    TSyncHint result{
        .SyncId = ++InflightDDiskSyncIdGenerator,
        .Host = host,
        .Range = range,
        .ReadyToStart = inflightSync.SyncStartTrigger.GetFuture()};

    if (!HasInflightFlush(host, range)) {
        inflightSync.SyncStartTrigger.SetValue();
    }

    InflightDDiskSyncMap.AddRange(
        result.SyncId,
        range,
        std::move(inflightSync));

    return result;
}

void TBlocksDirtyMap::EndRangeSync(ui64 syncId, bool success)
{
    auto inflightSync = InflightDDiskSyncMap.ExtractRange(syncId);
    if (!inflightSync) {
        return;
    }

    if (success) {
        DDiskStates[inflightSync->Value.DestinationHost].RangeSynced(
            inflightSync->Range);
    }
}

void TBlocksDirtyMap::ClearRangeSyncs(THostIndex host)
{
    TVector<ui64> syncIds;
    InflightDDiskSyncMap.Enumerate(
        [&](TInflightDDiskSyncMap::TFindItem& item)
        {
            if (item.Value.DestinationHost == host) {
                syncIds.push_back(item.Key);
            }

            return TInflightDDiskSyncMap::EEnumerateContinuation::Continue;
        });

    // The triggers are set after the range syncs are removed, so that a
    // subscriber never runs inside the enumeration.
    TVector<NThreading::TPromise<void>> triggers;
    for (ui64 syncId: syncIds) {
        auto sync = InflightDDiskSyncMap.ExtractRange(syncId);
        Y_ABORT_UNLESS(sync);
        triggers.push_back(sync->Value.SyncStartTrigger);
    }
    for (auto& trigger: triggers) {
        trigger.TrySetValue();
    }
}

size_t TBlocksDirtyMap::GetHostCount() const
{
    return DDiskStates.size();
}

size_t TBlocksDirtyMap::GetInflightCount() const
{
    return Inflight.Size();
}

size_t TBlocksDirtyMap::GetFlushPendingCount() const
{
    return ReadyToFlush.size();
}

size_t TBlocksDirtyMap::GetErasePendingCount() const
{
    return ReadyToErase.size();
}

size_t TBlocksDirtyMap::GetEraseBelatedCount() const
{
    return ReadyToEraseBelated.size();
}

ui64 TBlocksDirtyMap::GetMinFlushPendingLsn() const
{
    if (ReadyToFlush.empty()) {
        return 0;
    }
    // TSet is ordered, so the first element is the minimum. O(1) access.
    return ReadyToFlush.begin()->Lsn;
}

ui64 TBlocksDirtyMap::GetMinErasePendingLsn() const
{
    if (ReadyToErase.empty()) {
        return 0;
    }
    // TSet is ordered, so the first element is the minimum. O(1) access.
    return ReadyToErase.begin()->Lsn;
}

std::optional<TPBufferKey> TBlocksDirtyMap::GetSafeBarrierForErase() const
{
    return Inflight.GetMinKey();
}

void TBlocksDirtyMap::LockPBuffer(TPBufferKey pBufferKey)
{
    auto item = Inflight.GetValue(pBufferKey);
    Y_ABORT_UNLESS(item.has_value());
    item->Value.LockPBuffer();
}

void TBlocksDirtyMap::UnlockPBuffer(TPBufferKey pBufferKey)
{
    auto item = Inflight.GetValue(pBufferKey);
    Y_ABORT_UNLESS(item.has_value());
    item->Value.UnlockPBuffer();
    if (MaybeCoverByRestoreBarrier(pBufferKey, item->Value)) {
        ReadyToErase.erase(pBufferKey);
        RemovePBuffer(pBufferKey);
    }
    MaybeAdvanceRestoreBarrier();
}

ILockableRanges::TLockRangeHandle TBlocksDirtyMap::LockDDiskRange(
    TBlockRange16 range,
    THostMask mask)
{
    // Checking that no record flushes to the DDisks over the range in which
    // the reading is being done.
    for (THostIndex host: mask) {
        if (host >= InflightFlushTransports.size() ||
            !InflightFlushTransports[host])
        {
            continue;
        }
        InflightFlushTransports[host]->EnumerateOverlapping(
            range,
            [](TInflightFlushTransportMap::TFindItem& item)
            {
                Y_ABORT_UNLESS(item.Value.Orphaned);
                return TInflightFlushTransportMap::EEnumerateContinuation::
                    Continue;
            });
    }

    const TLockRangeHandle handle = ++InflightDDiskReadsGenerator;
    InflightDDiskReads.AddRange(handle, range, mask);
    return handle;
}

void TBlocksDirtyMap::UnLockDDiskRange(TLockRangeHandle handle)
{
    InflightDDiskReads.RemoveRange(handle);
}

TPBufferKey TBlocksDirtyMap::GetPBufferKey(const TInflightInfo& inflight) const
{
    return TInflightMap::GetKeyByValue(inflight);
}

void TBlocksDirtyMap::Register(
    const TInflightInfo& inflight,
    EQueueType queueType)
{
    auto pBufferKey = TInflightMap::GetKeyByValue(inflight);

    switch (queueType) {
        case IReadyQueue::EQueueType::Clone: {
            ReadyToClone.insert(pBufferKey);

            ReadyToFlush.erase(pBufferKey);
            ReadyToErase.erase(pBufferKey);
            break;
        }
        case IReadyQueue::EQueueType::Flush: {
            ReadyToFlush.insert(pBufferKey);

            ReadyToClone.erase(pBufferKey);
            ReadyToErase.erase(pBufferKey);
            NotifyWorkQueued();
            break;
        }
        case IReadyQueue::EQueueType::Erase: {
            ReadyToErase.insert(pBufferKey);

            ReadyToClone.erase(pBufferKey);
            ReadyToFlush.erase(pBufferKey);
            NotifyWorkQueued();
            break;
        }
    }
}

void TBlocksDirtyMap::SetWorkQueuedCallback(std::function<void()> callback)
{
    WorkQueued = std::move(callback);
}

void TBlocksDirtyMap::NotifyWorkQueued()
{
    if (WorkQueued) {
        WorkQueued();
    }
}

void TBlocksDirtyMap::UnRegister(
    const TInflightInfo& inflight,
    EQueueType queueType)
{
    auto pBufferKey = TInflightMap::GetKeyByValue(inflight);

    switch (queueType) {
        case IReadyQueue::EQueueType::Clone: {
            ReadyToClone.erase(pBufferKey);
            break;
        }
        case IReadyQueue::EQueueType::Flush: {
            ReadyToFlush.erase(pBufferKey);
            break;
        }
        case IReadyQueue::EQueueType::Erase: {
            ReadyToErase.erase(pBufferKey);
            break;
        }
    }
}

void TBlocksDirtyMap::FlushCompleted(
    const TInflightInfo& inflight,
    THostMask ddisks)
{
    UpdateBehindOnFlushCompleted(inflight, ddisks);
}

void TBlocksDirtyMap::DataToPBufferAdded(
    const TInflightInfo& inflight,
    THostIndex host,
    EPBufferCounter counter)
{
    const auto range = TInflightMap::GetRangeByValue(inflight);
    const size_t byteCount = static_cast<size_t>(range.Size()) * BlockSize;
    auto& counters = PBufferCounters[host];

    switch (counter) {
        case IReadyQueue::EPBufferCounter::Total: {
            counters.Current.Add(byteCount);
            counters.Total.Add(byteCount);
            break;
        }
        case IReadyQueue::EPBufferCounter::Locked: {
            counters.CurrentLocked.Add(byteCount);
            counters.TotalLocked.Add(byteCount);
            break;
        }
    }
}

void TBlocksDirtyMap::DataFromPBufferReleased(
    const TInflightInfo& inflight,
    THostIndex host,
    EPBufferCounter counter)
{
    const auto range = TInflightMap::GetRangeByValue(inflight);
    const size_t byteCount = static_cast<size_t>(range.Size()) * BlockSize;

    auto& counters = PBufferCounters[host];

    switch (counter) {
        case IReadyQueue::EPBufferCounter::Total: {
            counters.Current.Sub(byteCount);
            break;
        }
        case IReadyQueue::EPBufferCounter::Locked: {
            counters.CurrentLocked.Sub(byteCount);
            break;
        }
    }
}

void TBlocksDirtyMap::OnBehindChanged()
{
    ++StateGeneration;
}

bool TBlocksDirtyMap::NeedFlush() const
{
    return !ReadyToFlush.empty();
}

bool TBlocksDirtyMap::NeedErase() const
{
    return !ReadyToErase.empty() || !ReadyToEraseBelated.empty();
}

bool TBlocksDirtyMap::NeedPersist() const
{
    return StateGeneration > PersistedStateGeneration;
}

TDirtyMapStateProto TBlocksDirtyMap::GetStateForPersist() const
{
    bool hasFreshDDisk = false;
    for (const auto& ddiskState: DDiskStates) {
        if (ddiskState.GetState() == TDDiskState::EState::Fresh) {
            hasFreshDDisk = true;
            break;
        }
    }

    TDirtyMapStateProto result;
    auto* restoreBarrier = result.MutableRestoreBarrier();
    restoreBarrier->SetGeneration(TargetRestoreBarrier.Generation);
    restoreBarrier->SetLsn(TargetRestoreBarrier.Lsn);
    if (!hasFreshDDisk) {
        return result;
    }

    for (const auto& ddiskState: DDiskStates) {
        ddiskState.Save(result.AddDDiskStates());
    }

    return result;
}

TPBufferKey TBlocksDirtyMap::GetTargetRestoreBarrier() const
{
    return TargetRestoreBarrier;
}

TDirtyMapStateProto TBlocksDirtyMap::MakeFutureState(
    const TVChunkConfig& vChunkConfig,
    bool isTouched) const
{
    TDirtyMapStateProto result = GetStateForPersist();
    while (result.DDiskStatesSize() < vChunkConfig.GetHostCount()) {
        result.AddDDiskStates();
    }

    const THostMask newDDisks = vChunkConfig.GetDDisks();
    const THostMask added = newDDisks.Exclude(DesiredDDisks);
    const THostMask removed = DesiredDDisks.Exclude(newDDisks);

    for (THostIndex host: added) {
        TDDiskState state(ArenaAllocator, BlockCount);
        state.Init(nullptr, BlockCount, isTouched ? 0 : BlockCount);
        state.Save(result.MutableDDiskStates(host));
    }
    for (THostIndex host: removed) {
        result.MutableDDiskStates(host)->ClearBehind();
    }

    return result;
}

void TBlocksDirtyMap::StatePersisted(
    ui32 persistGeneration,
    TPBufferKey persistedRestoreBarrier)
{
    Y_ABORT_UNLESS(persistGeneration <= StateGeneration);
    Y_ABORT_UNLESS(persistedRestoreBarrier <= TargetRestoreBarrier);
    PersistedStateGeneration = Max(PersistedStateGeneration, persistGeneration);

    if (persistedRestoreBarrier > RestoreBarrier) {
        RestoreBarrier = persistedRestoreBarrier;
        ForgetBelowRestoreBarrier();
    }
}

ui32 TBlocksDirtyMap::GetCurrentGeneration() const
{
    return StateGeneration;
}

void TBlocksDirtyMap::Trim()
{
    Inflight.Trim();
}

TDirtyMapStats TBlocksDirtyMap::GetStats() const
{
    TArenaPoolStats memStats;

    for (const auto& ddiskState: DDiskStates) {
        memStats.Aggregate(ddiskState.GetMemoryStats());
    }

    return {
        .InflightCount = GetInflightCount(),
        .ReadyToFlushCount = GetFlushPendingCount(),
        .ReadyToEraseCount = GetErasePendingCount(),
        .ReadRequestCount = Stats.ReadRequestCount,
        .ReadFromDDiskCount = Stats.ReadFromDDiskCount,
        .ReadFromPBufferCount = Stats.ReadFromPBufferCount,
        .CrossNodeFlushCount = Stats.CrossNodeFlushCount,
        .InNodeFlushCount = Stats.InNodeFlushCount,
        .DDisksMemoryStats = memStats,
    };
}

TDirtyMapHostStats TBlocksDirtyMap::GetHostStats(THostIndex host) const
{
    const auto ddiskTotalBytes =
        host < DDiskStates.size() && DesiredDDisks.Get(host)
            ? BlockCount * BlockSize
            : 0;
    const auto freshTotalBytes =
        host < DDiskStates.size()
            ? static_cast<ui64>(DDiskStates[host].GetFreshBlockCount()) *
                  BlockSize
            : 0;
    const auto rottenTotalBytes =
        host < DDiskStates.size()
            ? static_cast<ui64>(DDiskStates[host].GetRottenBlockCount()) *
                  BlockSize
            : 0;

    return {
        .PBufferCounters = host < PBufferCounters.size() ? PBufferCounters[host]
                                                         : TPBufferCounters(),
        .PBuffersUsage = GetPBuffersUsage(host),
        .DDiskTotalBytes = ddiskTotalBytes,
        .FreshTotalBytes = freshTotalBytes,
        .RottenTotalBytes = rottenTotalBytes,
    };
}

const TPBufferCounters& TBlocksDirtyMap::GetPBufferCounters(
    THostIndex host) const
{
    Y_ABORT_UNLESS(host < PBufferCounters.size());
    return PBufferCounters[host];
}

TCountAndSize TBlocksDirtyMap::GetPBuffersUsage(THostIndex host) const
{
    if (host >= PBufferCounters.size()) {
        return {};
    }

    return PBufferCounters[host].Current;
}

TString TBlocksDirtyMap::DebugPrintPBuffers() const
{
    TInstant now = TInstant::Now();
    TStringBuilder result;
    Inflight.Enumerate(
        [&](const TInflightMap::TFindItem& item)
        {
            result << "  " << item.Key.Print() << item.Range.Print()
                   << item.Value.DebugPrint(now) << "\n";
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    return result;
}

TString TBlocksDirtyMap::DebugPrintPBuffersUsage() const
{
    TStringBuilder result;
    for (size_t h = 0; h < PBufferCounters.size(); ++h) {
        result << "  H" << h << PBufferCounters[h].DebugPrint() << ";\n";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintLockedDDiskRanges()
{
    TStringBuilder result;
    InflightDDiskReads.Enumerate(
        [&](TInflightDDiskReadsMap::TFindItem& item)
        {
            result << item.Range.Print() << item.Value.Print() << ";";
            return TInflightDDiskReadsMap::EEnumerateContinuation::Continue;
        });
    return result;
}

TString TBlocksDirtyMap::DebugPrintDDiskState() const
{
    TStringBuilder result;
    for (THostIndex h = 0; h < DDiskStates.size(); ++h) {
        result << PrintHostIndex(h);

        const bool disabled = DisabledHosts.Get(h);
        const bool desired = DesiredDDisks.Get(h);
        if (disabled) {
            result << "-";
        } else if (desired) {
            result << "*";
        } else {
            result << "+";
        }

        result << DDiskStates[h].DebugPrint() << ";";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintReadyToClone() const
{
    TStringBuilder result;
    for (auto pBufferKey: ReadyToClone) {
        result << pBufferKey.Print() << ";";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintReadyToFlush() const
{
    TStringBuilder result;
    for (auto pBufferKey: ReadyToFlush) {
        result << pBufferKey.Print() << ";";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintReadyToErase() const
{
    TStringBuilder result;
    for (auto pBufferKey: ReadyToErase) {
        result << pBufferKey.Print() << ";";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintBehind() const
{
    TStringBuilder result;
    for (THostIndex h = 0; h < GetHostCount(); ++h) {
        auto behind = DDiskStates[h].DebugPrintBehind();
        if (behind.empty()) {
            continue;
        }
        result << "  " << PrintHostIndex(h) << ": " << behind << "\n";
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintBehindBrief() const
{
    TStringBuilder result;
    result << "Current gen:" << GetCurrentGeneration()
           << ", Persisted gen:" << PersistedStateGeneration
           << ", Barrier:" << TargetRestoreBarrier.Print() << "/"
           << RestoreBarrier.Print() << " ";
    for (THostIndex h = 0; h < GetHostCount(); ++h) {
        auto brief = DDiskStates[h].DebugPrintBehindBrief();
        if (brief) {
            result << PrintHostIndex(h) << ":" << brief;
        }
    }
    return result;
}

TString TBlocksDirtyMap::DebugPrintInflightSync() const
{
    TStringBuilder result;
    InflightDDiskSyncMap.Enumerate(
        [&](const TInflightDDiskSyncMap::TFindItem& item)
        {
            result << PrintHostIndex(item.Value.DestinationHost) << item.Range
                   << (item.Value.SyncStartTrigger.IsReady() ? "ready" : "wait")
                   << ";";

            return TInflightDDiskSyncMap::EEnumerateContinuation::Continue;
        });
    return result;
}

void TBlocksDirtyMap::ResizeHosts(size_t newHostCount)
{
    Y_ABORT_UNLESS(newHostCount <= MaxHostCount);
    Y_ABORT_UNLESS(DDiskStates.size() == PBufferCounters.size());

    if (newHostCount <= PBufferCounters.size()) {
        return;
    }

    PBufferCounters.resize(newHostCount);
    while (DDiskStates.size() < newHostCount) {
        DDiskStates.emplace_back(ArenaAllocator, BlockCount);
    }
    InflightFlushTransports.resize(newHostCount);
}

THostMask TBlocksDirtyMap::FilterLocations(
    THostMask mask,
    TBlockRange16 range) const
{
    THostMask result = mask.Exclude(DisabledHosts);
    for (THostIndex h: result) {
        if (!DDiskStates[h].CanReadFromDDisk(range)) {
            result.Reset(h);
        }
    }
    return result;
}

TReadRangeHint TBlocksDirtyMap::MakeReadRangeHint(
    THostMask mask,
    TPBufferKey pBufferKey,
    TBlockRange16 range,
    ui16 offsetBlocks)
{
    if (mask.Empty()) {
        mask = FilterLocations(DesiredDDisks, range);
    } else if (pBufferKey.Lsn == 0) {
        mask = mask.LogicalAnd(DesiredDDisks);
        mask = FilterLocations(mask, range);
    }
    mask = mask.Exclude(DisabledHosts);
    if (mask.Empty()) {
        mask = mask.Union(DesiredDDisks);
        // If we don't have enabled hosts, we can return error or fail on
        // assert. Or we can try to use disabled hosts because it could return
        // to life. We choose 2 option and try to read from desired hosts.
    }
    Y_ABORT_UNLESS(!mask.Empty(), "MakeReadRangeHint empty mask");

    return TReadRangeHint(
        mask,
        pBufferKey,
        TBlockRange16::WithLength(offsetBlocks, range.Size()),
        range,
        pBufferKey.Lsn == 0 ? TRangeLock(weak_from_this(), range, mask)
                            : TRangeLock(weak_from_this(), pBufferKey));
}

void TBlocksDirtyMap::UpdateBehindOnFlushCompleted(
    const TInflightInfo& inflight,
    THostMask ddisks)
{
    // Check that one of the DDisks tracks missing data. In this case it needs
    // to be notified about the data flush to DDisk.
    bool needNotify = AnyOf(
        DDiskStates,
        [](const TDDiskState& ddisk) { return ddisk.IsTrackingEnabled(); });

    if (!needNotify) {
        return;
    }

    const auto state = inflight.GetState();
    const auto range = TInflightMap::GetRangeByValue(inflight);
    Y_ABORT_UNLESS(state == TInflightInfo::EState::PBufferFlushed);

    for (THostIndex host = 0; host < GetHostCount(); ++host) {
        DDiskStates[host].OnRangeFlushed(
            range,
            ddisks.Get(host) ? TDDiskState::EFlushCompletion::Completed
                             : TDDiskState::EFlushCompletion::Missed);
    }
}

bool TBlocksDirtyMap::HasOlderUnflushedOverlap(
    TPBufferKey pBufferKey,
    TBlockRange16 range)
{
    bool found = false;
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& overlap)
        {
            const auto state = overlap.Value.GetState();
            const bool onDDisk =
                state == TInflightInfo::EState::PBufferFlushed ||
                state == TInflightInfo::EState::PBufferErased;
            if (overlap.Key < pBufferKey && !onDDisk) {
                found = true;
                return TInflightMap::EEnumerateContinuation::Stop;
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });
    return found;
}

bool TBlocksDirtyMap::HasOlderOverlap(
    TPBufferKey pBufferKey,
    TBlockRange16 range)
{
    bool found = false;
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& overlap)
        {
            if (overlap.Key < pBufferKey) {
                found = true;
                return TInflightMap::EEnumerateContinuation::Stop;
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });
    return found;
}

size_t TBlocksDirtyMap::GetFlushTransportRegistryCountDebugOnly() const
{
    return CountIf(
        InflightFlushTransports,
        [](const auto& transports) { return transports != nullptr; });
}

TString TBlocksDirtyMap::CheckInvariantsDebugOnly() const
{
    using EState = TInflightInfo::EState;
    using TTransportItem = TInflightFlushTransportMap::TFindItem;
    using TTransportContinuation =
        TInflightFlushTransportMap::EEnumerateContinuation;

    TStringBuilder error;

    // Pending Syncs to one DDisk cover disjoint blocks. A Sync belongs to a
    // record exactly while the record has that request in flight.
    for (THostIndex host = 0; host < InflightFlushTransports.size(); ++host) {
        if (!InflightFlushTransports[host]) {
            continue;
        }
        const TInflightFlushTransportMap& transports =
            *InflightFlushTransports[host];
        if (transports.Empty()) {
            error << "the registry of pending Syncs to " << PrintHostIndex(host)
                  << " is empty";
            return error;
        }

        const bool enabled =
            DesiredDDisks.Get(host) && !DisabledHosts.Get(host);
        transports.Enumerate(
            [&](const TTransportItem& transport)
            {
                size_t overlaps = 0;
                transports.EnumerateOverlapping(
                    transport.Range,
                    [&](const TTransportItem&)
                    {
                        ++overlaps;
                        return TTransportContinuation::Continue;
                    });

                const auto record = Inflight.GetValue(transport.Key);
                const bool requested =
                    record && record->Value.GetInflightFlushes().Get(host);

                TStringBuf problem;
                if (overlaps != 1) {
                    problem = "overlaps another pending Sync to the DDisk";
                } else if (transport.Value.Orphaned) {
                    if (requested) {
                        problem = "is orphaned, but its record requests it";
                    }
                } else if (!enabled) {
                    problem = "to a disabled or removed DDisk is not orphaned";
                } else if (!record) {
                    problem = "has no record";
                } else if (record->Range != transport.Range) {
                    problem = "differs from the range of its record";
                } else if (
                    !requested ||
                    record->Value.GetState() != EState::PBufferFlushing)
                {
                    problem = "is not requested by its record";
                }

                if (!problem) {
                    return TTransportContinuation::Continue;
                }
                error << "the pending Sync of " << transport.Key.Print()
                      << transport.Range.Print() << " to "
                      << PrintHostIndex(host) << " " << problem;
                return TTransportContinuation::Stop;
            });
        if (error) {
            return error;
        }
    }

    Inflight.Enumerate(
        [&](const TInflightMap::TFindItem& item)
        {
            const TInflightInfo& record = item.Value;

            for (THostIndex host: record.GetInflightFlushes()) {
                const TInflightFlushTransportMap* transports =
                    host < InflightFlushTransports.size()
                        ? InflightFlushTransports[host].get()
                        : nullptr;
                const auto transport =
                    transports ? transports->GetValue(item.Key) : std::nullopt;
                if (!transport || transport->Value.Orphaned) {
                    error << "the record " << item.Key.Print()
                          << " requests a flush to " << PrintHostIndex(host)
                          << ", but has no pending Sync to it";
                    return TInflightMap::EEnumerateContinuation::Stop;
                }
            }

            if (record.NeedsFlushRequest() && !ReadyToFlush.contains(item.Key))
            {
                error << "the record " << item.Key.Print()
                      << " needs a flush request, but is not queued for flush";
                return TInflightMap::EEnumerateContinuation::Stop;
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });
    if (error) {
        return error;
    }

    // A queue holds only existing records in the states it serves.
    auto checkQueue = [&](const auto& queue,
                          TStringBuf name,
                          std::initializer_list<EState> states)
    {
        for (const TPBufferKey pBufferKey: queue) {
            const auto record = Inflight.GetValue(pBufferKey);
            if (!record) {
                error << "the " << name << " queue holds the unknown record "
                      << pBufferKey.Print();
                return;
            }
            if (Find(states, record->Value.GetState()) == states.end()) {
                error << "the " << name << " queue holds the record "
                      << pBufferKey.Print() << " in a state it does not serve";
                return;
            }
        }
    };
    checkQueue(ReadyToClone, "clone", {EState::PBufferIncompleteWrite});
    if (error) {
        return error;
    }
    checkQueue(
        ReadyToFlush,
        "flush",
        {EState::PBufferWritten, EState::PBufferFlushing});
    if (error) {
        return error;
    }
    checkQueue(ReadyToErase, "erase", {EState::PBufferFlushed});
    if (error) {
        return error;
    }

    // A range sync that has not started waits for a pending Sync, whose
    // completion starts it.
    InflightDDiskSyncMap.Enumerate(
        [&](const TInflightDDiskSyncMap::TFindItem& sync)
        {
            if (!sync.Value.SyncStartTrigger.IsReady() &&
                !HasInflightFlush(sync.Value.DestinationHost, sync.Range))
            {
                error << "the range sync " << sync.Key << sync.Range.Print()
                      << " of " << PrintHostIndex(sync.Value.DestinationHost)
                      << " has not started, but no pending Sync holds it back";
                return TInflightDDiskSyncMap::EEnumerateContinuation::Stop;
            }
            return TInflightDDiskSyncMap::EEnumerateContinuation::Continue;
        });

    return error;
}

bool TBlocksDirtyMap::HasInflightFlush(
    THostIndex host,
    TBlockRange16 range) const
{
    return host < InflightFlushTransports.size() &&
           InflightFlushTransports[host] &&
           InflightFlushTransports[host]->HasOverlaps(range);
}

void TBlocksDirtyMap::OrphanFlushTransports()
{
    for (THostIndex host = 0; host < InflightFlushTransports.size(); ++host) {
        if (!InflightFlushTransports[host] ||
            (DesiredDDisks.Get(host) && !DisabledHosts.Get(host)))
        {
            continue;
        }
        InflightFlushTransports[host]->Enumerate(
            [](TInflightFlushTransportMap::TFindItem& item)
            {
                item.Value.Orphaned = true;
                return TInflightFlushTransportMap::EEnumerateContinuation::
                    Continue;
            });
    }
}

void TBlocksDirtyMap::OnFlushTransportFinished(
    THostIndex host,
    TBlockRange16 range)
{
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& item)
        {
            if (item.Value.NeedsFlushRequest()) {
                Register(item.Value, IReadyQueue::EQueueType::Flush);
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    // The triggers are set after the enumeration: a range sync may end
    // as soon as it starts.
    TVector<NThreading::TPromise<void>> triggers;
    InflightDDiskSyncMap.EnumerateOverlapping(
        range,
        [&](TInflightDDiskSyncMap::TFindItem& item)
        {
            auto& sync = item.Value;
            if (!sync.SyncStartTrigger.IsReady() &&
                sync.DestinationHost == host &&
                !HasInflightFlush(host, item.Range))
            {
                triggers.push_back(sync.SyncStartTrigger);
            }
            return TInflightDDiskSyncMap::EEnumerateContinuation::Continue;
        });
    for (auto& trigger: triggers) {
        trigger.TrySetValue();
    }
}

bool TBlocksDirtyMap::CheckEraseAbility(
    TBlockRange16 range,
    TInflightInfo& inflightInfo)
{
    if (StateGeneration == PersistedStateGeneration) {
        // All current red blocks persisted. Can erase.
        return true;
    }

    if (inflightInfo.GetPersistGeneration() &&
        inflightInfo.GetPersistGeneration() <= PersistedStateGeneration)
    {
        // Red blocks already persisted. Can erase.
        return true;
    }

    const bool eraseBlocked = AnyOf(
        DDiskStates,
        [&](const TDDiskState& ddiskState)
        {
            return ddiskState.IsTrackingEnabled() &&
                   ddiskState.HasBehindOverlapping(range);
        });

    if (!eraseBlocked) {
        // Don't overlaps with red blocks. Can erase.
        return true;
    }

    if (!inflightInfo.GetPersistGeneration()) {
        // The red blocks from this inflightInfo are already in the current
        // generation. Start waiting for data with the current or newer
        // generation to be persisted.
        inflightInfo.SetPersistGeneration(StateGeneration);
    }
    return false;
}

void TBlocksDirtyMap::RemovePBuffer(TPBufferKey pBufferKey)
{
    Y_ABORT_UNLESS(!ReadyToFlush.contains(pBufferKey));
    Y_ABORT_UNLESS(!ReadyToErase.contains(pBufferKey));

    const bool removed = Inflight.RemoveRange(pBufferKey);
    Y_ABORT_UNLESS(removed);
}

void TBlocksDirtyMap::MaybeAdvanceRestoreBarrier()
{
    std::optional<TPBufferKey> minUnflushed;
    TVector<TPBufferKey> coverable;
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
        {
            const auto& inflight = item.Value;
            if (inflight.IsDataOnlyInPBuffers()) {
                if (!minUnflushed || item.Key < *minUnflushed) {
                    minUnflushed = item.Key;
                }
            } else if (inflight.CanBeCoveredByRestoreBarrier()) {
                coverable.push_back(item.Key);
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    TPBufferKey target;
    for (const auto pBufferKey: coverable) {
        // The barrier stays below every record not yet flushed.
        if ((!minUnflushed || pBufferKey < *minUnflushed) &&
            pBufferKey > target)
        {
            target = pBufferKey;
        }
    }

    if (target > TargetRestoreBarrier) {
        TargetRestoreBarrier = target;
        ++StateGeneration;
    }
}

bool TBlocksDirtyMap::MaybeCoverByRestoreBarrier(
    TPBufferKey pBufferKey,
    TInflightInfo& inflight)
{
    if (pBufferKey > RestoreBarrier || !inflight.CanBeCoveredByRestoreBarrier())
    {
        return false;
    }

    inflight.MarkCoveredByRestoreBarrier();
    return true;
}

void TBlocksDirtyMap::ForgetBelowRestoreBarrier()
{
    TVector<TPBufferKey> forgotten;
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
        {
            if (MaybeCoverByRestoreBarrier(item.Key, item.Value)) {
                forgotten.push_back(item.Key);
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    for (const auto pBufferKey: forgotten) {
        ReadyToErase.erase(pBufferKey);
        RemovePBuffer(pBufferKey);
    }
}

////////////////////////////////////////////////////////////////////////////////

bool TBlocksDirtyMap::TInfoEraseBelated::operator<(
    const TInfoEraseBelated& other) const
{
    auto makeTuple = [](const TInfoEraseBelated& info)
    {
        return std::tie(info.PBufferKey, info.Hosts);
    };

    return makeTuple(*this) < makeTuple(other);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
