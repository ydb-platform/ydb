#include "inflight_info.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/format.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

TInflightInfo::TInflightInfo(
    IReadyQueue* readyQueue,
    THostMask desiredDDisks,
    THostMask disabled)
    : ReadyQueue(readyQueue)
    , StartAt(TInstant::Now())
    , DesiredDDisks(desiredDDisks)
    , Disabled(disabled)
{
    // Pending: no PBuffer holds the data yet, so nothing is registered in a
    // ready queue and no bytes are accounted. The write is not acknowledged, so
    // reads ignore it (PBufferPendingWrite reads from DDisk, never blocks).
}

TInflightInfo::TInflightInfo(TInflightInfo&& other) noexcept
    : ReadyQueue(other.ReadyQueue)
    , StartAt(other.StartAt)
    , QuorumReadyPromise(std::move(other.QuorumReadyPromise))
    , PersistGeneration(other.PersistGeneration)
    , PBuffersLockCount(other.PBuffersLockCount)
    , State(other.State)
    , DesiredDDisks(other.DesiredDDisks)
    , Disabled(other.Disabled)
    , WriteHosts(other.WriteHosts)
    , HostsWithAbandonedWrites(other.HostsWithAbandonedWrites)
    , FlushRequested(other.FlushRequested)
    , FlushConfirmed(other.FlushConfirmed)
    , EraseRequested(other.EraseRequested)
    , EraseConfirmed(other.EraseConfirmed)
{
    other.ReadyQueue = nullptr;
    other.PBuffersLockCount = 0;
}

TInflightInfo::~TInflightInfo()
{
    if (!ReadyQueue) {
        return;
    }

    Y_ABORT_UNLESS(PBuffersLockCount == 0);
    Y_ABORT_UNLESS(WriteHosts.WithCopy.Exclude(WriteHosts.Requested).Empty());
}

void TInflightInfo::Detach()
{
    ReadyQueue = nullptr;
}

void TInflightInfo::RestorePBuffer(THostIndex host)
{
    Y_ABORT_UNLESS(
        State == EState::PBufferPendingWrite ||
        State == EState::PBufferIncompleteWrite ||
        State == EState::PBufferWritten);
    Y_ABORT_UNLESS(!WriteHosts.Requested.Get(host));
    Y_ABORT_UNLESS(!WriteHosts.WithCopy.Get(host));

    WriteHosts.Requested.Set(host);
    WriteHosts.WithCopy.Set(host);
    WriteHosts.Confirmed.Set(host);

    ApplyBytes(host, IReadyQueue::EPBufferCounter::Total, true);

    if (WriteHosts.WithCopy.Count() >= QuorumDirectBlockGroupHostCount) {
        if (QuorumReadyPromise.Initialized()) {
            QuorumReadyPromise.TrySetValue();
        }

        SetState(EState::PBufferWritten);
        ReadyQueue->Register(*this, IReadyQueue::EQueueType::Flush);
    } else {
        SetState(EState::PBufferIncompleteWrite);
        ReadyQueue->Register(*this, IReadyQueue::EQueueType::Clone);
    }
}

void TInflightInfo::OnWritten(TWriteHostsState hosts)
{
    Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
    Y_ABORT_UNLESS(WriteHosts.WithCopy.Count() == 0);
    Y_ABORT_UNLESS(hosts.WithCopy.Count() >= QuorumDirectBlockGroupHostCount);

    Y_ABORT_UNLESS(hosts.WithCopy.Exclude(hosts.Requested).Empty());
    Y_ABORT_UNLESS(hosts.GetFullyAnswered().Exclude(hosts.Requested).Empty());

    WriteHosts = hosts;
    SetState(EState::PBufferWritten);

    ApplyBytes(WriteHosts.Requested, IReadyQueue::EPBufferCounter::Total, true);
    ReadyQueue->Register(*this, IReadyQueue::EQueueType::Flush);
}

void TInflightInfo::OnWriteWithoutQuorum(TWriteHostsState hosts)
{
    Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
    Y_ABORT_UNLESS(WriteHosts.WithCopy.Count() == 0);
    // A record with no requested host has nothing to erase or to cover.
    Y_ABORT_UNLESS(!hosts.Requested.Empty());
    Y_ABORT_UNLESS(hosts.WithCopy.Count() < QuorumDirectBlockGroupHostCount);

    Y_ABORT_UNLESS(hosts.WithCopy.Exclude(hosts.Requested).Empty());
    Y_ABORT_UNLESS(hosts.GetFullyAnswered().Exclude(hosts.Requested).Empty());

    WriteHosts = hosts;
    SetState(EState::PBufferDiscarded);

    ApplyBytes(WriteHosts.Requested, IReadyQueue::EPBufferCounter::Total, true);
    MaybeQueryErase();
}

void TInflightInfo::OnBelatedWrite(TWriteHostsState hosts)
{
    Y_ABORT_UNLESS(hosts.Requested.Exclude(WriteHosts.Requested).Empty());
    // The last write response of a host comes only once.
    Y_ABORT_UNLESS(hosts.GetFullyAnswered()
                       .LogicalAnd(WriteHosts.GetFullyAnswered())
                       .Empty());

    WriteHosts.Merge(hosts);
    HostsWithAbandonedWrites =
        HostsWithAbandonedWrites.Exclude(hosts.GetFullyAnswered());
    if (IsErasePhase()) {
        MaybeQueryErase();
    }
}

void TInflightInfo::AbandonWrites(THostMask hosts)
{
    Y_ABORT_UNLESS(hosts.Exclude(WriteHosts.Requested).Empty());

    HostsWithAbandonedWrites = HostsWithAbandonedWrites.Union(
        hosts.Exclude(WriteHosts.GetFullyAnswered()));
}

TInflightInfo::EState TInflightInfo::GetState() const
{
    return State;
}

NThreading::TFuture<void> TInflightInfo::GetQuorumReadyFuture()
{
    if (!QuorumReadyPromise.Initialized()) {
        QuorumReadyPromise = NThreading::NewPromise<void>();
    }
    return QuorumReadyPromise.GetFuture();
}

TReadSource TInflightInfo::ReadMask() const
{
    switch (State) {
        case EState::PBufferPendingWrite:
            // The write is not acknowledged yet, so it is invisible to reads:
            // read the pre-write data from DDisk (Lsn=0). Never blocks.
            return {.Mask = THostMask::MakeAll(MaxHostCount), .PBufferKey = {}};

        case EState::PBufferIncompleteWrite:
            // Reading will be possible only after receiving a quorum.
            return {.Mask = THostMask::MakeEmpty(), .PBufferKey = {}};

        case EState::PBufferWritten:
        case EState::PBufferFlushing:
            // The data is written to PBuffer, but not transferred to DDisk.
            // Will read from confirmed PBuffer at this inflight's Lsn.
            return {.Mask = WriteHosts.WithCopy, .PBufferKey = GetPBufferKey()};

        case EState::PBufferFlushed:
        case EState::PBufferDiscarded:
        case EState::PBufferErased:
            // Flushed bytes are on DDisk. A discarded write is invisible,
            // so the previous DDisk bytes are read. Erased is either case.
            // Lsn=0 selects that DDisk read.
            return {.Mask = THostMask::MakeAll(MaxHostCount), .PBufferKey = {}};
    }
}

THostIndex TInflightInfo::RequestFlush(THostIndex destination)
{
    Y_ABORT_UNLESS(
        State == EState::PBufferWritten || State == EState::PBufferFlushing);

    if (!DesiredDDisks.Exclude(Disabled).Get(destination)) {
        // Requested flush to absent or disabled host.
        return InvalidHostIndex;
    }

    if (FlushRequested.Get(destination)) {
        // Flush to destination already requested.
        return InvalidHostIndex;
    }

    if (WriteHosts.WithCopy.Get(destination)) {
        // Flush from PBuffer to DDisk inside same node.
        SetState(EState::PBufferFlushing);
        FlushRequested.Set(destination);
        return destination;
    }

    for (auto source: WriteHosts.WithCopy.Exclude(Disabled)) {
        // Cross-node flushing.
        SetState(EState::PBufferFlushing);
        FlushRequested.Set(destination);
        return source;
    }

    // TODO. All hosts are disabled. Need to figure out what to do in this case.
    for (auto source: WriteHosts.WithCopy) {
        SetState(EState::PBufferFlushing);
        FlushRequested.Set(destination);
        return source;
    }

    Y_ABORT_UNLESS(false);
}

void TInflightInfo::ConfirmFlush(THostIndex host)
{
    if (!DesiredDDisks.Get(host)) {
        return;
    }

    Y_ABORT_UNLESS(State == EState::PBufferFlushing);
    Y_ABORT_UNLESS(FlushRequested.Get(host));
    Y_ABORT_UNLESS(!FlushConfirmed.Get(host));

    FlushConfirmed.Set(host);
    ReadyQueue->InflightFlushFinished(*this, host);
    MaybeAdvanceToFlushed();
}

void TInflightInfo::FlushFailed(THostIndex host)
{
    if (!DesiredDDisks.Get(host)) {
        return;
    }

    Y_ABORT_UNLESS(State == EState::PBufferFlushing);
    Y_ABORT_UNLESS(FlushRequested.Get(host));
    Y_ABORT_UNLESS(!FlushConfirmed.Get(host));

    FlushRequested.Reset(host);
    ReadyQueue->Register(*this, IReadyQueue::EQueueType::Flush);
    ReadyQueue->InflightFlushFinished(*this, host);
}

THostMask TInflightInfo::GetInflightFlushes() const
{
    return FlushRequested.Exclude(FlushConfirmed);
}

void TInflightInfo::RequestErase(THostIndex host)
{
    Y_ABORT_UNLESS(IsErasePhase());
    Y_ABORT_UNLESS(WriteHosts.Confirmed.Get(host));
    Y_ABORT_UNLESS(!EraseRequested.Get(host));
    Y_ABORT_UNLESS(!EraseConfirmed.Get(host));
    Y_ABORT_UNLESS(PBuffersLockCount == 0);

    EraseRequested.Set(host);
}

void TInflightInfo::ConfirmErase(THostIndex host)
{
    Y_ABORT_UNLESS(IsErasePhase());
    Y_ABORT_UNLESS(EraseRequested.Get(host));
    Y_ABORT_UNLESS(!EraseConfirmed.Get(host));
    Y_ABORT_UNLESS(PBuffersLockCount == 0);

    EraseConfirmed.Set(host);
    MaybeAdvanceToErased();
}

void TInflightInfo::EraseFailed(THostIndex host)
{
    Y_ABORT_UNLESS(IsErasePhase() || State == EState::PBufferErased);
    Y_ABORT_UNLESS(!EraseConfirmed.Get(host));
    Y_ABORT_UNLESS(PBuffersLockCount == 0);

    if (State == EState::PBufferErased) {
        // Belated error response after config has been changed.
        Y_ABORT_UNLESS(Disabled.Get(host));
        return;
    }

    EraseRequested.Reset(host);
    MaybeQueryErase();
}

THostMask TInflightInfo::GetEraseNeeded() const
{
    return WriteHosts.Confirmed.Exclude(Disabled)
        .Exclude(EraseRequested)
        .Exclude(EraseConfirmed);
}

THostMask TInflightInfo::GetHostsErasedByLsn() const
{
    return WriteHosts.WithCopy.Exclude(WriteHosts.Uncertain)
        .Exclude(HostsWithAbandonedWrites)
        .Exclude(Disabled);
}

THostMask TInflightInfo::GetHostsErasedByBarrier() const
{
    return WriteHosts.Requested.Exclude(GetHostsErasedByLsn());
}

bool TInflightInfo::HasUnflushedData() const
{
    switch (State) {
        case EState::PBufferPendingWrite:
        case EState::PBufferIncompleteWrite:
        case EState::PBufferWritten:
        case EState::PBufferFlushing:
            return true;
        case EState::PBufferFlushed:
        case EState::PBufferDiscarded:
        case EState::PBufferErased:
            return false;
    }
}

bool TInflightInfo::CanBeCoveredByRestoreBarrier() const
{
    // The restore barrier ends only flushed and discarded records that no
    // read holds.
    if (HasUnflushedData() || PBuffersLockCount != 0) {
        return false;
    }
    // Every host that has not confirmed the erase is left to the barrier.
    const THostMask unerased = WriteHosts.Requested.Exclude(EraseConfirmed);
    return !unerased.Empty() &&
           unerased.Exclude(GetHostsErasedByBarrier()).Empty();
}

bool TInflightInfo::TryCoverByRestoreBarrier(TPBufferKey restoreBarrier)
{
    if (GetPBufferKey() > restoreBarrier || !CanBeCoveredByRestoreBarrier()) {
        return false;
    }

    SetState(EState::PBufferErased);
    return true;
}

void TInflightInfo::UpdateHosts(
    THostMask added,
    THostMask removed,
    THostMask disabled)
{
    switch (State) {
        case EState::PBufferPendingWrite:
        case EState::PBufferIncompleteWrite:
        case EState::PBufferWritten: {
            // Just update DesiredDDisks and Disabled.
            DesiredDDisks = DesiredDDisks.Union(added).Exclude(removed);
            Disabled = disabled;
            break;
        }
        case EState::PBufferFlushing: {
            // Just update DesiredDDisks and Disabled.
            const auto unavailableDDisks = disabled.Union(removed);
            const auto droppedFlushes =
                GetInflightFlushes().LogicalAnd(unavailableDDisks);

            DesiredDDisks = DesiredDDisks.Union(added).Exclude(removed);
            Disabled = disabled;
            FlushRequested = FlushRequested.Exclude(unavailableDDisks);
            FlushConfirmed = FlushConfirmed.Exclude(removed);

            auto notRequestsFlushes =
                DesiredDDisks.Exclude(Disabled).Exclude(FlushRequested);
            if (!notRequestsFlushes.Empty()) {
                // New desired added. Will flush to it.
                ReadyQueue->Register(*this, IReadyQueue::EQueueType::Flush);
            }

            for (const auto host: droppedFlushes) {
                ReadyQueue->InflightFlushFinished(*this, host);
            }

            MaybeAdvanceToFlushed();
            break;
        }
        case EState::PBufferFlushed:
        case EState::PBufferDiscarded: {
            // Already flushed or discarded, do not reconfigure DesiredDDisks.
            Disabled = disabled;
            MaybeQueryErase();
            break;
        }
        case EState::PBufferErased: {
            // Nothing to do.
        } break;
    }

    CheckInvariants();
}

void TInflightInfo::LockPBuffer()
{
    Y_ABORT_UNLESS(
        State == EState::PBufferWritten || State == EState::PBufferFlushing ||
        State == EState::PBufferFlushed);
    Y_ABORT_UNLESS(EraseRequested.Empty());

    ++PBuffersLockCount;

    if (PBuffersLockCount == 1) {
        // When lsn locked for reading, we should not erase it.
        ReadyQueue->UnRegister(*this, IReadyQueue::EQueueType::Erase);
        ApplyBytes(
            WriteHosts.Requested,
            IReadyQueue::EPBufferCounter::Locked,
            true);
    }
}

void TInflightInfo::UnlockPBuffer()
{
    Y_ABORT_UNLESS(
        State == EState::PBufferWritten || State == EState::PBufferFlushing ||
        State == EState::PBufferFlushed);
    Y_ABORT_UNLESS(PBuffersLockCount > 0);

    --PBuffersLockCount;

    if (PBuffersLockCount == 0) {
        ApplyBytes(
            WriteHosts.Requested,
            IReadyQueue::EPBufferCounter::Locked,
            false);
        MaybeQueryErase();
    }
}

void TInflightInfo::SetPersistGeneration(ui32 persistGeneration)
{
    Y_ABORT_UNLESS(PersistGeneration == 0);

    PersistGeneration = persistGeneration;
}

ui32 TInflightInfo::GetPersistGeneration() const
{
    return PersistGeneration;
}

TString TInflightInfo::DebugPrint(TInstant now) const
{
    TStringBuilder result;
    result << " " << FormatDuration(now - StartAt) << ", " << ToString(State)
           << ", locks:" << PBuffersLockCount << ", pgen:" << PersistGeneration
           << ", dd:" << DesiredDDisks.Print() << ", d:" << Disabled.Print()
           << ", wr:" << WriteHosts.Requested.Print()
           << ", wc:" << WriteHosts.WithCopy.Print()
           << ", wa:" << WriteHosts.GetFullyAnswered().Print()
           << ", ab:" << HostsWithAbandonedWrites.Print()
           << ", fr:" << FlushRequested.Print()
           << ", fc:" << FlushConfirmed.Print()
           << ", er:" << EraseRequested.Print()
           << ", ec:" << EraseConfirmed.Print();

    return result;
}

void TInflightInfo::ApplyBytes(
    THostIndex host,
    IReadyQueue::EPBufferCounter counter,
    bool add) const
{
    if (!ReadyQueue) {
        return;
    }

    if (add) {
        ReadyQueue->DataToPBufferAdded(*this, host, counter);
    } else {
        ReadyQueue->DataFromPBufferReleased(*this, host, counter);
    }
}

void TInflightInfo::ApplyBytes(
    THostMask mask,
    IReadyQueue::EPBufferCounter counter,
    bool add) const
{
    for (auto host: mask) {
        ApplyBytes(host, counter, add);
    }
}

void TInflightInfo::SetState(EState newState)
{
    if (State == newState) {
        return;
    }

    switch (newState) {
        case EState::PBufferPendingWrite:
            Y_ABORT_UNLESS(false, "Cannot transition to initial state");
            break;
        case EState::PBufferIncompleteWrite:
            Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
            break;
        case EState::PBufferWritten:
            Y_ABORT_UNLESS(
                State == EState::PBufferPendingWrite ||
                State == EState::PBufferIncompleteWrite);
            break;
        case EState::PBufferFlushing:
            Y_ABORT_UNLESS(State == EState::PBufferWritten);
            break;
        case EState::PBufferFlushed:
            Y_ABORT_UNLESS(State == EState::PBufferFlushing);
            break;
        case EState::PBufferDiscarded:
            Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
            break;
        case EState::PBufferErased:
            Y_ABORT_UNLESS(
                State == EState::PBufferFlushed ||
                State == EState::PBufferDiscarded);
            break;
    }

    State = newState;
    CheckInvariants();

    if (State == EState::PBufferFlushed) {
        ReadyQueue->UnRegister(*this, IReadyQueue::EQueueType::Flush);
        ReadyQueue->FlushCompleted(*this, FlushConfirmed);
    }
    if (State == EState::PBufferErased) {
        ApplyBytes(
            WriteHosts.Requested,
            IReadyQueue::EPBufferCounter::Total,
            false);
    }
}

void TInflightInfo::CheckInvariants() const
{
    Y_ABORT_UNLESS(WriteHosts.WithCopy.Exclude(WriteHosts.Requested).Empty());
    Y_ABORT_UNLESS(
        FlushConfirmed.Exclude(Disabled).Exclude(FlushRequested).Empty());
    Y_ABORT_UNLESS(
        FlushRequested.Exclude(Disabled).Exclude(DesiredDDisks).Empty());
    Y_ABORT_UNLESS(EraseConfirmed.Exclude(EraseRequested).Empty());
    // A record under a read lock has no erase requested.
    Y_ABORT_UNLESS(EraseRequested.Empty() || PBuffersLockCount == 0);
    Y_ABORT_UNLESS(EraseRequested.Exclude(WriteHosts.Confirmed).Empty());
    Y_ABORT_UNLESS(
        HostsWithAbandonedWrites.Exclude(WriteHosts.Requested).Empty());
    Y_ABORT_UNLESS(
        HostsWithAbandonedWrites.LogicalAnd(WriteHosts.GetFullyAnswered())
            .Empty());
    Y_ABORT_UNLESS(
        WriteHosts.GetFullyAnswered().Exclude(WriteHosts.Requested).Empty());

    switch (State) {
        case EState::PBufferPendingWrite:
            Y_ABORT_UNLESS(WriteHosts.Requested.Empty());
            Y_ABORT_UNLESS(WriteHosts.GetFullyAnswered().Empty());
            Y_ABORT_UNLESS(WriteHosts.WithCopy.Empty());
            Y_ABORT_UNLESS(FlushRequested.Empty());
            Y_ABORT_UNLESS(FlushConfirmed.Empty());
            Y_ABORT_UNLESS(EraseRequested.Empty());
            Y_ABORT_UNLESS(EraseConfirmed.Empty());
            break;
        case EState::PBufferIncompleteWrite:
            Y_ABORT_UNLESS(FlushRequested.Empty());
            Y_ABORT_UNLESS(FlushConfirmed.Empty());
            Y_ABORT_UNLESS(EraseRequested.Empty());
            Y_ABORT_UNLESS(EraseConfirmed.Empty());
            Y_ABORT_UNLESS(
                WriteHosts.WithCopy.Count() < QuorumDirectBlockGroupHostCount);
            break;
        case EState::PBufferWritten:
            Y_ABORT_UNLESS(
                WriteHosts.WithCopy.Count() >= QuorumDirectBlockGroupHostCount);
            Y_ABORT_UNLESS(FlushRequested.Empty());
            Y_ABORT_UNLESS(FlushConfirmed.Empty());
            Y_ABORT_UNLESS(EraseRequested.Empty());
            Y_ABORT_UNLESS(EraseConfirmed.Empty());
            break;
        case EState::PBufferFlushing:
            Y_ABORT_UNLESS(
                WriteHosts.WithCopy.Count() >= QuorumDirectBlockGroupHostCount);
            Y_ABORT_UNLESS(EraseRequested.Empty());
            Y_ABORT_UNLESS(EraseConfirmed.Empty());
            break;
        case EState::PBufferFlushed:
            Y_ABORT_UNLESS(
                FlushConfirmed.Count() >= QuorumDirectBlockGroupHostCount);
            Y_ABORT_UNLESS(GetInflightFlushes().Empty());
            break;
        case EState::PBufferDiscarded:
        case EState::PBufferErased:
            Y_ABORT_UNLESS(GetInflightFlushes().Empty());
            break;
    }

    if (State == EState::PBufferErased) {
        Y_ABORT_UNLESS(
            EraseConfirmed.Exclude(Disabled) == GetHostsErasedByLsn());
        Y_ABORT_UNLESS(PBuffersLockCount == 0);
    }
}

void TInflightInfo::MaybeAdvanceToFlushed()
{
    Y_ABORT_UNLESS(State == EState::PBufferFlushing);

    if (DesiredDDisks.Exclude(Disabled) == FlushConfirmed.Exclude(Disabled) &&
        FlushConfirmed.Count() >= QuorumDirectBlockGroupHostCount)
    {
        SetState(EState::PBufferFlushed);
        MaybeQueryErase();
    }
}

void TInflightInfo::MaybeAdvanceToErased()
{
    Y_ABORT_UNLESS(IsErasePhase());

    if (AllPBuffersErasedByLsn()) {
        SetState(EState::PBufferErased);
    }
}

void TInflightInfo::MaybeQueryErase()
{
    if (PBuffersLockCount != 0 || State == EState::PBufferWritten ||
        State == EState::PBufferFlushing)
    {
        return;
    }

    Y_ABORT_UNLESS(IsErasePhase());

    if (!GetEraseNeeded().Empty()) {
        ReadyQueue->Register(*this, IReadyQueue::EQueueType::Erase);
    }
}

bool TInflightInfo::IsErasePhase() const
{
    return State == EState::PBufferFlushed || State == EState::PBufferDiscarded;
}

bool TInflightInfo::AllPBuffersErasedByLsn() const
{
    return WriteHosts.Requested.Exclude(EraseConfirmed).Empty();
}

TPBufferKey TInflightInfo::GetPBufferKey() const
{
    return ReadyQueue->GetPBufferKey(*this);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
