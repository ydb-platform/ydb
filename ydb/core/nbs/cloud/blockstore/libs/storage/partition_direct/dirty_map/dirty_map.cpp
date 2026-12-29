#include "dirty_map.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range_algorithms.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/map.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

namespace {
template <typename T>
TVector<TPBufferKey> DoMakePBufferKeys(std::span<const T> segments)
{
    TVector<TPBufferKey> result;
    result.reserve(segments.size());
    for (const auto& segment: segments) {
        result.push_back(segment.PBufferKey);
    }
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TReadRangeHint::TReadRangeHint(
    THostMask hostMask,
    TPBufferKey pBufferKey,
    TBlockRange64 requestRelativeRange,
    TBlockRange64 vchunkRange,
    TRangeLock&& lock)
    : HostMask(hostMask)
    , PBufferKey(pBufferKey)
    , RequestRelativeRange(requestRelativeRange)
    , VChunkRange(vchunkRange)
    , Lock(std::move(lock))
{}

TReadRangeHint::TReadRangeHint(TReadRangeHint&& other) noexcept = default;
TReadRangeHint& TReadRangeHint::operator=(
    TReadRangeHint&& other) noexcept = default;

TString TReadRangeHint::DebugPrint() const
{
    return TStringBuilder()
           << PBufferKey.Lsn << "{" << HostMask.Print() << VChunkRange.Print()
           << RequestRelativeRange.Print() << "};";
}

TString TReadHint::DebugPrint() const
{
    if (RangeHints.empty()) {
        return (WaitReady.IsReady()) ? "WaitReady:Ready" : "WaitReady:NotReady";
    }

    TStringBuilder result;
    for (const auto& hint: RangeHints) {
        result << hint.DebugPrint();
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

// static
TVector<TPBufferKey> TPBufferSegment::MakePBufferKeys(
    std::span<const TPBufferSegment> segments)
{
    TVector<TPBufferKey> result;
    result.reserve(segments.size());
    for (const auto& segment: segments) {
        result.push_back(segment.PBufferKey);
    }
    return result;
}

TString TPBufferSegment::DebugPrint(bool brief) const
{
    if (brief) {
        return ToString(PBufferKey.Lsn);
    }
    return TStringBuilder() << PBufferKey.Lsn << Range.Print();
}

////////////////////////////////////////////////////////////////////////////////

TString TFlushHint::DebugPrint(bool brief) const
{
    TStringBuilder builder;
    bool first = true;
    for (const auto& segment: Segments) {
        if (!first) {
            builder << ",";
        }
        builder << segment.DebugPrint(brief);
        first = false;
    }
    return builder;
}

////////////////////////////////////////////////////////////////////////////////

void TFlushHints::AddHint(
    THostIndex source,
    THostIndex destination,
    TPBufferKey pBufferKey,
    TBlockRange64 range)
{
    Hints[THostRoute{
              .SourceHostIndex = source,
              .DestinationHostIndex = destination}]
        .Segments.emplace_back(pBufferKey, range);
}

bool TFlushHints::Empty() const
{
    return Hints.empty();
}

const TFlushHints::THints& TFlushHints::GetAllHints() const
{
    return Hints;
}

TFlushHints::THints TFlushHints::TakeAllHints()
{
    return std::move(Hints);
}

TString TFlushHints::DebugPrint() const
{
    TStringBuilder builder;
    for (const auto& [route, hint]: Hints) {
        builder << route.DebugPrint() << ":" << hint.DebugPrint(false) << ";";
    }
    return builder;
}

////////////////////////////////////////////////////////////////////////////////

TString TEraseSegment::DebugPrint(bool brief) const
{
    if (brief) {
        return ToString(PBufferKey.Lsn);
    }
    return PBufferKey.Print();
}

TString TEraseHint::DebugPrint(bool brief) const
{
    TStringBuilder builder;
    bool first = true;
    for (const auto& segment: Segments) {
        if (!first) {
            builder << ",";
        }
        builder << segment.DebugPrint(brief);
        first = false;
    }
    return builder;
}

void TEraseHints::AddHint(THostIndex host, TPBufferKey pBufferKey)
{
    Hints[host].Segments.emplace_back(pBufferKey);
}

bool TEraseHints::Empty() const
{
    return Hints.empty();
}

const TEraseHints::THints& TEraseHints::GetAllHints() const
{
    return Hints;
}

TEraseHints::THints TEraseHints::TakeAllHints()
{
    return std::move(Hints);
}

TString TEraseHints::DebugPrint() const
{
    TStringBuilder builder;
    for (const auto& [host, hint]: Hints) {
        builder << PrintHostIndex(host) << ":" << hint.DebugPrint(false) << ";";
    }
    return builder;
}

////////////////////////////////////////////////////////////////////////////////

void TDDiskState::Init(ui64 totalBlockCount, ui64 operationalBlockCount)
{
    TotalBlockCount = totalBlockCount;
    SetFlushWatermark(operationalBlockCount);
    SetReadWatermark(operationalBlockCount);
}

void TDDiskState::SwitchOffline()
{
    State = EState::Disabled;
    FlushableBlockCount = 0;
    OperationalBlockCount = 0;
}

TDDiskState::EState TDDiskState::GetState() const
{
    return State;
}

bool TDDiskState::CanReadFromDDisk(TBlockRange64 range) const
{
    return State == EState::Operational || range.End < OperationalBlockCount;
}

bool TDDiskState::NeedFlushToDDisk(TBlockRange64 range) const
{
    return State == EState::Operational || range.Start < FlushableBlockCount;
}

void TDDiskState::SetReadWatermark(ui64 blockCount)
{
    OperationalBlockCount = blockCount;
    UpdateState();
}

void TDDiskState::SetFlushWatermark(ui64 blockCount)
{
    FlushableBlockCount = blockCount;
    UpdateState();
}

ui64 TDDiskState::GetOperationalBlockCount() const
{
    return OperationalBlockCount;
}

TString TDDiskState::DebugPrint() const
{
    return TStringBuilder()
           << "{" << ToString(State) << "," << OperationalBlockCount << ","
           << FlushableBlockCount << "}";
}

void TDDiskState::UpdateState()
{
    Y_ABORT_UNLESS(OperationalBlockCount <= TotalBlockCount);
    Y_ABORT_UNLESS(FlushableBlockCount <= TotalBlockCount);

    State = (OperationalBlockCount == TotalBlockCount &&
             FlushableBlockCount == TotalBlockCount)
                ? EState::Operational
                : EState::Fresh;
}

////////////////////////////////////////////////////////////////////////////////

TString TPBufferCounters::DebugPrint() const
{
    TStringBuilder result;

    result << "{CurrentRecordsCount:" << CurrentRecordsCount << ", "
           << "CurrentBytesCount:" << CurrentBytesCount << ", "
           << "TotalRecordsCount:" << TotalRecordsCount << ", "
           << "TotalBytesCount:" << TotalBytesCount << ", "
           << "CurrentLockedRecordsCount:" << CurrentLockedRecordsCount << ", "
           << "CurrentLockedBytesCount:" << CurrentLockedBytesCount << ", "
           << "TotalLockedRecordsCount:" << TotalLockedRecordsCount << ", "
           << "TotalLockedBytesCount:" << TotalLockedBytesCount << "}";

    return result;
}

////////////////////////////////////////////////////////////////////////////////

TBlocksDirtyMap::TBlocksDirtyMap(
    const TVChunkConfig& vChunkConfig,
    ui32 blockSize,
    ui64 blockCount)
    : BlockSize(blockSize)
    , BlockCount(blockCount)
    , DDiskStates(vChunkConfig.GetHostCount())
    , PBufferCounters(vChunkConfig.GetHostCount())
{
    UpdateConfig(vChunkConfig);
}

void TBlocksDirtyMap::UpdateConfig(const TVChunkConfig& vChunkConfig)
{
    const THostMask added = vChunkConfig.GetDDisks().Exclude(DesiredDDisks);
    const THostMask removed = DesiredDDisks.Exclude(vChunkConfig.GetDDisks());

    DesiredDDisks = vChunkConfig.GetDDisks();
    DisabledHosts = vChunkConfig.GetDisabledHosts();

    // When a new disk appears, it doesn't have all the data. Need to set its
    // watermark level.
    for (auto indx: added) {
        const auto watermark = vChunkConfig.GetWatermark(indx);
        DDiskStates[indx].Init(
            BlockCount,
            watermark ? *watermark / BlockSize : BlockCount);
    }

    if (removed.Empty()) {
        return;
    }

    for (auto indx: removed) {
        DDiskStates[indx].SwitchOffline();
    }

    TVector<TPBufferKey> erased;
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
        {
            TInflightInfo& inflightItem = item.Value;
            inflightItem.RemoveHosts(removed);
            if (inflightItem.GetState() == TInflightInfo::EState::PBufferErased)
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
}

void TBlocksDirtyMap::ResizeHosts(size_t newHostCount)
{
    Y_ABORT_UNLESS(newHostCount <= MaxHostCount);
    Y_ABORT_UNLESS(newHostCount >= PBufferCounters.size());
    Y_ABORT_UNLESS(newHostCount >= DDiskStates.size());

    PBufferCounters.resize(newHostCount);
    DDiskStates.resize(newHostCount);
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

void TBlocksDirtyMap::RestorePBuffer(
    TPBufferKey pBufferKey,
    TBlockRange64 range,
    THostIndex host)
{
    Y_ABORT_UNLESS(host < PBufferCounters.size());

    if (auto item = Inflight.GetValue(pBufferKey)) {
        Y_ABORT_UNLESS(item->Range == range);

        auto& inflight = item->Value;
        inflight.RestorePBuffer(host);
    } else {
        Inflight.AddRange(
            pBufferKey,
            range,
            TInflightInfo(this, pBufferKey, range.Size() * BlockSize, host));
    }
}

// Create multiple readRangeHints for specified range with possible overlapping
// with inflight requests
TReadHint TBlocksDirtyMap::MakeReadHint(TBlockRange64 range)
{
    TReadHint result;
    if (!Inflight.HasOverlaps(range)) {   // read from ddisk
        result.RangeHints.push_back(MakeReadRangeHint({}, {}, range, 0));
        return result;
    }

    bool shouldWaitQuorum = false;
    TStackVec<TWeightedRange> ranges;
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& item)
        {
            const auto readMask = item.Value.ReadMask();
            if (readMask.Empty()) {
                shouldWaitQuorum = true;
                result.WaitReady = item.Value.GetQuorumReadyFuture();
                result.RangeHints.clear();
                return TInflightMap::EEnumerateContinuation::Stop;
            }

            if (!readMask.OnlyDDisk()) {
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

    ui64 offsetBlocks{};
    for (auto& nonOverlappingRange: nonOverlappingRanges) {
        auto pBufferKey = nonOverlappingRange.Key;

        if (pBufferKey.Lsn == 0) {
            auto hint = MakeReadRangeHint(
                {},
                {},
                nonOverlappingRange.Range,
                offsetBlocks);
            result.RangeHints.push_back(std::move(hint));
        } else {
            auto item = Inflight.GetValue(pBufferKey);
            Y_ABORT_UNLESS(item);
            const auto readMask = item->Value.ReadMask();
            Y_DEBUG_ABORT_UNLESS(!readMask.Empty());

            auto hint = MakeReadRangeHint(
                readMask.Mask,
                pBufferKey,
                nonOverlappingRange.Range,
                offsetBlocks);
            result.RangeHints.push_back(std::move(hint));
        }

        offsetBlocks += nonOverlappingRange.Range.Size();
    }

    return result;
}

bool TBlocksDirtyMap::HasOlderOverlap(
    TPBufferKey key,
    TBlockRange64 range,
    IReadyQueue::EQueueType queue)
{
    bool found = false;
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& overlap)
        {
            using EState = TInflightInfo::EState;
            const auto state = overlap.Value.GetState();
            // A flushed record can still be replayed on restart until its
            // erase is confirmed. Keep the newer copy durable until then.
            const bool awaitingErase = state == EState::PBufferFlushed ||
                                       state == EState::PBufferErasing;
            if (overlap.Key < key &&
                (state == EState::PBufferPendingWrite ||
                 state == EState::PBufferWritten ||
                 state == EState::PBufferFlushing ||
                 (queue == IReadyQueue::EQueueType::Erase && awaitingErase)))
            {
                found = true;
                return TInflightMap::EEnumerateContinuation::Stop;
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });
    return found;
}

TFlushHints TBlocksDirtyMap::MakeFlushHint(size_t batchSize)
{
    TFlushHints result;

    if (ReadyToFlush.size() < batchSize) {
        return result;
    }

    if (!DesiredDDisks.LogicalAnd(DisabledHosts).Empty()) {
        // We can't make a flush while DDisk is unavailable. Will wait until it
        // becomes available or is excluded.
        return result;
    }

    TSet<TPBufferKey> readyToFlush;
    readyToFlush.swap(ReadyToFlush);

    for (TPBufferKey pBufferKey: readyToFlush) {
        auto item = Inflight.GetValue(pBufferKey);
        Y_ABORT_UNLESS(item);
        auto& val = item->Value;

        // A late sync of an older generation must never overwrite newer data.
        if (InflightDDiskReads.HasOverlaps(item->Range) ||
            HasOlderOverlap(
                pBufferKey,
                item->Range,
                IReadyQueue::EQueueType::Flush))
        {
            ReadyToFlush.insert(pBufferKey);
            continue;
        }

        for (THostIndex destination: DesiredDDisks) {
            if (!DDiskStates[destination].NeedFlushToDDisk(item->Range)) {
                continue;
            }

            const THostIndex source =
                val.RequestFlush(destination, DisabledHosts);
            if (source != InvalidHostIndex) {
                result.AddHint(source, destination, item->Key, item->Range);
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

    TSet<TPBufferKey> readyToErase;
    readyToErase.swap(ReadyToErase);

    for (TPBufferKey pBufferKey: readyToErase) {
        auto item = Inflight.GetValue(pBufferKey);
        Y_ABORT_UNLESS(item);

        if (HasOlderOverlap(
                pBufferKey,
                item->Range,
                IReadyQueue::EQueueType::Erase))
        {
            ReadyToErase.insert(pBufferKey);
            continue;
        }

        auto& val = item->Value;

        for (THostIndex host: val.GetEraseNeeded()) {
            val.RequestErase(host);

            if (DisabledHosts.Get(host)) {
                // We can't handle this situation properly. Barrier cleanup
                // will help us.
                if (val.ConfirmErase(host)) {
                    const bool removed = Inflight.RemoveRange(item->Key);
                    Y_ABORT_UNLESS(removed);
                    break;
                }
            } else {
                result.AddHint(host, item->Key);
            }
        }
    }

    return result;
}

TEraseHints TBlocksDirtyMap::MakeEraseBelatedHint()
{
    TEraseHints result;

    TSet<TInfoEraseBelated> readyToEraseBelated;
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
    TBlockRange64 range)
{
    const bool inserted = Inflight.AddRange(
        pBufferKey,
        range,
        TInflightInfo(this, pBufferKey, range.Size() * BlockSize));
    Y_ABORT_UNLESS(inserted);
}

void TBlocksDirtyMap::WriteFinished(
    TPBufferKey pBufferKey,
    TBlockRange64 range,
    THostMask requested,
    THostMask confirmed)
{
    // Every write is pre-registered as pending at generation time (see
    // RegisterInflightWrite), so the entry always exists here.
    auto item = Inflight.GetValue(pBufferKey);
    Y_ABORT_UNLESS(item);
    Y_ABORT_UNLESS(item->Range == range);

    if (confirmed.Count() < QuorumDirectBlockGroupHostCount) {
        const bool removed = Inflight.RemoveRange(pBufferKey);
        Y_ABORT_UNLESS(removed);
        return;
    }

    item->Value.OnWritten(requested, confirmed);
}

void TBlocksDirtyMap::FlushFinished(
    THostRoute route,
    const TVector<TPBufferKey>& flushOk,
    const TVector<TPBufferKey>& flushFailed)
{
    if (!DesiredDDisks.Get(route.DestinationHostIndex)) {
        // Evacuation drops the destination from the flush masks. A temporary
        // outage keeps it there, so the outstanding reply still matters.
        return;
    }

    for (TPBufferKey pBufferKey: flushOk) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The item was deleted when the host was disabled.
            continue;
        }
        auto& inflight = item->Value;

        inflight.ConfirmFlush(route.DestinationHostIndex);
    }

    for (TPBufferKey pBufferKey: flushFailed) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The item was deleted when the host was disabled.
            continue;
        }
        auto& inflight = item->Value;

        inflight.FlushFailed(route.DestinationHostIndex);
    }
}

void TBlocksDirtyMap::EraseFinished(
    THostIndex host,
    const TVector<TPBufferKey>& eraseOk,
    const TVector<TPBufferKey>& eraseFailed)
{
    for (TPBufferKey pBufferKey: eraseOk) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The item was deleted when the host was disabled.
            continue;
        }
        auto& inflight = item->Value;

        if (inflight.ConfirmErase(host)) {
            const bool removed = Inflight.RemoveRange(item->Key);
            Y_ABORT_UNLESS(removed);
        }
    }

    for (TPBufferKey pBufferKey: eraseFailed) {
        auto item = Inflight.GetValue(pBufferKey);
        if (!item) {
            // The item was deleted when the host was disabled.
            continue;
        }
        auto& inflight = item->Value;

        inflight.EraseFailed(host);
    }
}

void TBlocksDirtyMap::UpdateBelatedEraseQueue(
    THostMask completedWrites,
    TPBufferKey pBufferKey)
{
    const auto item = Inflight.GetValue(pBufferKey);
    const bool unknownLsn = item == std::nullopt;
    const bool erasingInProgress =
        item &&
        (item->Value.GetState() == TInflightInfo::EState::PBufferErasing ||
         item->Value.GetState() == TInflightInfo::EState::PBufferErased);

    if (unknownLsn || erasingInProgress) {
        ReadyToEraseBelated.emplace(TInfoEraseBelated{
            .PBufferKey = pBufferKey,
            .Hosts = completedWrites});
    }
}

void TBlocksDirtyMap::MarkFresh(THostIndex host, ui64 bytesOffset)
{
    DDiskStates[host].SetReadWatermark(bytesOffset / BlockSize);
    DDiskStates[host].SetFlushWatermark(bytesOffset / BlockSize);
}

std::optional<ui64> TBlocksDirtyMap::GetFreshWatermark(THostIndex host) const
{
    if (DDiskStates[host].GetState() == TDDiskState::EState::Operational) {
        return std::nullopt;
    }
    return DDiskStates[host].GetOperationalBlockCount() * BlockSize;
}

void TBlocksDirtyMap::SetReadWatermark(THostIndex host, ui64 bytesOffset)
{
    DDiskStates[host].SetReadWatermark(bytesOffset / BlockSize);
}

void TBlocksDirtyMap::SetFlushWatermark(THostIndex host, ui64 bytesOffset)
{
    DDiskStates[host].SetFlushWatermark(bytesOffset / BlockSize);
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

const TPBufferCounters& TBlocksDirtyMap::GetPBufferCounters(
    THostIndex host) const
{
    Y_ABORT_UNLESS(host < PBufferCounters.size());
    return PBufferCounters[host];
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
}

ILockableRanges::TLockRangeHandle TBlocksDirtyMap::LockDDiskRange(
    TBlockRange64 range,
    THostMask mask)
{
    // Checking that there are no inflight flushes for the range in which the
    // reading is being done.
    Inflight.EnumerateOverlapping(
        range,
        [&](TInflightMap::TFindItem& item)
        {
            const auto state = item.Value.GetState();

            if (state == TInflightInfo::EState::PBufferFlushing) {
                Y_ABORT_UNLESS(
                    item.Value.GetRequestedFlushes().LogicalAnd(mask).Empty());
            }
            return TInflightMap::EEnumerateContinuation::Continue;
        });

    const TLockRangeHandle handle = ++InflightDDiskReadsGenerator;
    InflightDDiskReads.AddRange(handle, range, mask);
    return handle;
}

void TBlocksDirtyMap::UnLockDDiskRange(TLockRangeHandle handle)
{
    InflightDDiskReads.RemoveRange(handle);
}

void TBlocksDirtyMap::Register(TPBufferKey pBufferKey, EQueueType queueType)
{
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
            break;
        }
        case IReadyQueue::EQueueType::Erase: {
            ReadyToErase.insert(pBufferKey);

            ReadyToClone.erase(pBufferKey);
            ReadyToFlush.erase(pBufferKey);
            break;
        }
    }
}

void TBlocksDirtyMap::UnRegister(TPBufferKey pBufferKey)
{
    ReadyToErase.erase(pBufferKey);
    ReadyToClone.erase(pBufferKey);
    ReadyToFlush.erase(pBufferKey);
}

void TBlocksDirtyMap::DataToPBufferAdded(
    THostIndex host,
    EPBufferCounter counter,
    size_t byteCount)
{
    auto& counters = PBufferCounters[host];

    switch (counter) {
        case IReadyQueue::EPBufferCounter::Total: {
            counters.CurrentRecordsCount++;
            counters.CurrentBytesCount += byteCount;
            counters.TotalRecordsCount++;
            counters.TotalBytesCount += byteCount;
            break;
        }
        case IReadyQueue::EPBufferCounter::Locked: {
            counters.CurrentLockedRecordsCount++;
            counters.CurrentLockedBytesCount += byteCount;
            counters.TotalLockedRecordsCount++;
            counters.TotalLockedBytesCount += byteCount;
            break;
        }
    }
}

void TBlocksDirtyMap::DataFromPBufferReleased(
    THostIndex host,
    EPBufferCounter counter,
    size_t byteCount)
{
    auto& counters = PBufferCounters[host];

    switch (counter) {
        case IReadyQueue::EPBufferCounter::Total: {
            Y_ABORT_UNLESS(counters.CurrentRecordsCount > 0);
            Y_ABORT_UNLESS(counters.CurrentBytesCount >= byteCount);

            counters.CurrentRecordsCount--;
            counters.CurrentBytesCount -= byteCount;
            break;
        }
        case IReadyQueue::EPBufferCounter::Locked: {
            Y_ABORT_UNLESS(counters.CurrentLockedRecordsCount > 0);
            Y_ABORT_UNLESS(counters.CurrentLockedBytesCount >= byteCount);

            counters.CurrentLockedRecordsCount--;
            counters.CurrentLockedBytesCount -= byteCount;
            break;
        }
    }
}

bool TBlocksDirtyMap::NeedFlush() const
{
    return !ReadyToFlush.empty();
}

bool TBlocksDirtyMap::NeedErase() const
{
    return !ReadyToErase.empty() || !ReadyToEraseBelated.empty();
}

TString TBlocksDirtyMap::DebugPrintPBuffers()
{
    TInstant now = TInstant::Now();
    TStringBuilder result;
    Inflight.Enumerate(
        [&](TInflightMap::TFindItem& item)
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

THostMask TBlocksDirtyMap::FilterLocations(
    THostMask mask,
    TBlockRange64 range) const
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
    TBlockRange64 range,
    ui64 offsetBlocks)
{
    if (mask.Empty()) {
        mask = FilterLocations(DesiredDDisks, range);
    } else if (pBufferKey.Lsn == 0) {
        mask = mask.LogicalAnd(DesiredDDisks);
        mask = FilterLocations(mask, range);
    }
    mask = mask.Exclude(DisabledHosts);
    if (mask.Empty()) {
        mask = mask.Include(DesiredDDisks);
        // If we don't have enabled hosts, we can return error or fail on
        // assert. Or we can try to use disabled hosts because it could return
        // to life. We choose 2 option and try to read from desired hosts.
    }
    Y_ABORT_UNLESS(!mask.Empty(), "MakeReadRangeHint empty mask");

    return TReadRangeHint(
        mask,
        pBufferKey,
        TBlockRange64::WithLength(offsetBlocks, range.Size()),
        range,
        pBufferKey.Lsn == 0 ? TRangeLock(this, range, mask)
                            : TRangeLock(this, pBufferKey));
}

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

TVector<TPBufferKey> MakePBufferKeys(std::span<const TPBufferSegment> segments)
{
    return DoMakePBufferKeys<TPBufferSegment>(segments);
}

TVector<TPBufferKey> MakePBufferKeys(std::span<const TEraseSegment> segments)
{
    return DoMakePBufferKeys<TEraseSegment>(segments);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
