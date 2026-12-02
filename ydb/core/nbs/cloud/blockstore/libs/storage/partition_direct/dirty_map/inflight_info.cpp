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
    , WriteRequested(other.WriteRequested)
    , WriteConfirmed(other.WriteConfirmed)
    , HostsWithAllWritesAnswered(other.HostsWithAllWritesAnswered)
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
    Y_ABORT_UNLESS(WriteConfirmed.Exclude(WriteRequested).Empty());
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
    Y_ABORT_UNLESS(!WriteRequested.Get(host));
    Y_ABORT_UNLESS(!WriteConfirmed.Get(host));

    WriteRequested.Set(host);
    WriteConfirmed.Set(host);
    HostsWithAllWritesAnswered.Set(host);

    ApplyBytes(host, IReadyQueue::EPBufferCounter::Total, true);

    if (WriteConfirmed.Count() >= QuorumDirectBlockGroupHostCount) {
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

void TInflightInfo::DiscardBelowQuorum(THostMask allHosts)
{
    Y_ABORT_UNLESS(State == EState::PBufferIncompleteWrite);
    Y_ABORT_UNLESS(WriteConfirmed.Count() < QuorumDirectBlockGroupHostCount);
    Y_ABORT_UNLESS(WriteConfirmed.Exclude(allHosts).Empty());

    const auto unseen = allHosts.Exclude(WriteRequested);
    WriteRequested = allHosts;
    ApplyBytes(unseen, IReadyQueue::EPBufferCounter::Total, true);

    ReadyQueue->UnRegister(*this, IReadyQueue::EQueueType::Clone);
    if (QuorumReadyPromise.Initialized()) {
        QuorumReadyPromise.TrySetValue();
    }

    SetState(EState::PBufferDiscarded);
    MaybeQueryErase();
}

void TInflightInfo::OnWritten(
    THostMask writeRequested,
    THostMask writeConfirmed,
    THostMask hostsWithAllWritesAnswered)
{
    Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
    Y_ABORT_UNLESS(WriteConfirmed.Count() == 0);
    Y_ABORT_UNLESS(writeConfirmed.Count() >= QuorumDirectBlockGroupHostCount);

    Y_ABORT_UNLESS(writeConfirmed.Exclude(writeRequested).Empty());
    Y_ABORT_UNLESS(hostsWithAllWritesAnswered.Exclude(writeRequested).Empty());

    WriteRequested = writeRequested;
    WriteConfirmed = writeConfirmed;
    HostsWithAllWritesAnswered = hostsWithAllWritesAnswered;
    SetState(EState::PBufferWritten);

    ApplyBytes(WriteRequested, IReadyQueue::EPBufferCounter::Total, true);
    ReadyQueue->Register(*this, IReadyQueue::EQueueType::Flush);
}

void TInflightInfo::OnWriteWithoutQuorum(
    THostMask writeRequested,
    THostMask writeConfirmed,
    THostMask hostsWithAllWritesAnswered)
{
    Y_ABORT_UNLESS(State == EState::PBufferPendingWrite);
    Y_ABORT_UNLESS(WriteConfirmed.Count() == 0);
    Y_ABORT_UNLESS(writeConfirmed.Count() < QuorumDirectBlockGroupHostCount);

    Y_ABORT_UNLESS(writeConfirmed.Exclude(writeRequested).Empty());
    Y_ABORT_UNLESS(hostsWithAllWritesAnswered.Exclude(writeRequested).Empty());

    WriteRequested = writeRequested;
    WriteConfirmed = writeConfirmed;
    HostsWithAllWritesAnswered = hostsWithAllWritesAnswered;
    SetState(EState::PBufferDiscarded);

    ApplyBytes(WriteRequested, IReadyQueue::EPBufferCounter::Total, true);
    MaybeQueryErase();
}

void TInflightInfo::OnBelatedWrite(
    THostMask hostsWithSuccessfulWrites,
    THostMask hostsWithAllWritesAnswered)
{
    Y_ABORT_UNLESS(hostsWithAllWritesAnswered.Exclude(WriteRequested).Empty());

    WriteConfirmed = WriteConfirmed.Union(hostsWithSuccessfulWrites);
    HostsWithAllWritesAnswered =
        HostsWithAllWritesAnswered.Union(hostsWithAllWritesAnswered);
    HostsWithAbandonedWrites =
        HostsWithAbandonedWrites.Exclude(hostsWithAllWritesAnswered);
    if (CanErase()) {
        MaybeQueryErase();
    }
}

void TInflightInfo::AbandonWrites(THostMask hosts)
{
    Y_ABORT_UNLESS(hosts.Exclude(WriteRequested).Empty());

    HostsWithAbandonedWrites = HostsWithAbandonedWrites.Union(
        hosts.Exclude(HostsWithAllWritesAnswered));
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
            return {.Mask = WriteConfirmed, .PBufferKey = GetPBufferKey()};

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

    if (WriteConfirmed.Get(destination)) {
        // Flush from PBuffer to DDisk inside same node.
        SetState(EState::PBufferFlushing);
        FlushRequested.Set(destination);
        return destination;
    }

    for (auto source: WriteConfirmed.Exclude(Disabled)) {
        // Cross-node flushing.
        SetState(EState::PBufferFlushing);
        FlushRequested.Set(destination);
        return source;
    }

    // TODO. All hosts are disabled. Need to figure out what to do in this case.
    for (auto source: WriteConfirmed) {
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
    Y_ABORT_UNLESS(CanErase());
    Y_ABORT_UNLESS(WriteConfirmed.Get(host));
    Y_ABORT_UNLESS(HostsWithAllWritesAnswered.Get(host));
    Y_ABORT_UNLESS(!EraseRequested.Get(host));
    Y_ABORT_UNLESS(!EraseConfirmed.Get(host));
    Y_ABORT_UNLESS(PBuffersLockCount == 0);

    EraseRequested.Set(host);
}

void TInflightInfo::ConfirmErase(THostIndex host)
{
    Y_ABORT_UNLESS(CanErase());
    Y_ABORT_UNLESS(EraseRequested.Get(host));
    Y_ABORT_UNLESS(!EraseConfirmed.Get(host));
    Y_ABORT_UNLESS(PBuffersLockCount == 0);

    EraseConfirmed.Set(host);
    MaybeAdvanceToErased();
}

void TInflightInfo::EraseFailed(THostIndex host)
{
    Y_ABORT_UNLESS(CanErase() || State == EState::PBufferErased);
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
    return WriteConfirmed.LogicalAnd(HostsWithAllWritesAnswered)
        .Exclude(Disabled)
        .Exclude(EraseRequested)
        .Exclude(EraseConfirmed);
}

bool TInflightInfo::IsDataOnlyInPBuffers() const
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
    if (IsDataOnlyInPBuffers() || PBuffersLockCount != 0) {
        return false;
    }
    // Every host that has not confirmed the erase is disabled, never
    // confirmed the write, or has a write that is no longer waited for.
    const THostMask unerased = WriteRequested.Exclude(EraseConfirmed);
    return !unerased.Empty() && unerased.Exclude(Disabled)
                                    .Exclude(HostsWithUnconfirmedWrite())
                                    .Exclude(HostsWithAbandonedWrites)
                                    .Empty();
}

void TInflightInfo::MarkCoveredByRestoreBarrier()
{
    Y_ABORT_UNLESS(CanBeCoveredByRestoreBarrier());

    SetState(EState::PBufferErased);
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
        ApplyBytes(WriteRequested, IReadyQueue::EPBufferCounter::Locked, true);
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
        ApplyBytes(WriteRequested, IReadyQueue::EPBufferCounter::Locked, false);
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
           << ", wr:" << WriteRequested.Print()
           << ", wc:" << WriteConfirmed.Print()
           << ", wa:" << HostsWithAllWritesAnswered.Print()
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
            Y_ABORT_UNLESS(
                State == EState::PBufferPendingWrite ||
                State == EState::PBufferIncompleteWrite);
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
        ApplyBytes(WriteRequested, IReadyQueue::EPBufferCounter::Total, false);
    }
}

void TInflightInfo::CheckInvariants() const
{
    Y_ABORT_UNLESS(WriteConfirmed.Exclude(WriteRequested).Empty());
    Y_ABORT_UNLESS(
        FlushConfirmed.Exclude(Disabled).Exclude(FlushRequested).Empty());
    Y_ABORT_UNLESS(
        FlushRequested.Exclude(Disabled).Exclude(DesiredDDisks).Empty());
    Y_ABORT_UNLESS(EraseConfirmed.Exclude(EraseRequested).Empty());
    Y_ABORT_UNLESS(EraseRequested.Exclude(WriteRequested).Empty());
    Y_ABORT_UNLESS(EraseRequested.Exclude(WriteConfirmed).Empty());
    Y_ABORT_UNLESS(HostsWithAbandonedWrites.Exclude(WriteRequested).Empty());
    Y_ABORT_UNLESS(
        HostsWithAbandonedWrites.LogicalAnd(HostsWithAllWritesAnswered)
            .Empty());
    Y_ABORT_UNLESS(HostsWithAllWritesAnswered.Exclude(WriteRequested).Empty());
    Y_ABORT_UNLESS(EraseRequested.Exclude(HostsWithAllWritesAnswered).Empty());

    switch (State) {
        case EState::PBufferPendingWrite:
            Y_ABORT_UNLESS(WriteRequested.Empty());
            Y_ABORT_UNLESS(HostsWithAllWritesAnswered.Empty());
            Y_ABORT_UNLESS(WriteConfirmed.Empty());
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
                WriteConfirmed.Count() < QuorumDirectBlockGroupHostCount);
            break;
        case EState::PBufferWritten:
            Y_ABORT_UNLESS(
                WriteConfirmed.Count() >= QuorumDirectBlockGroupHostCount);
            Y_ABORT_UNLESS(FlushRequested.Empty());
            Y_ABORT_UNLESS(FlushConfirmed.Empty());
            Y_ABORT_UNLESS(EraseRequested.Empty());
            Y_ABORT_UNLESS(EraseConfirmed.Empty());
            break;
        case EState::PBufferFlushing:
            Y_ABORT_UNLESS(
                WriteConfirmed.Count() >= QuorumDirectBlockGroupHostCount);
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
        // The restore barrier finishes disabled, unconfirmed and abandoned
        // hosts.
        const THostMask excused = Disabled.Union(HostsWithUnconfirmedWrite())
                                      .Union(HostsWithAbandonedWrites);
        Y_ABORT_UNLESS(
            EraseConfirmed.Exclude(excused) == WriteRequested.Exclude(excused));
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
    Y_ABORT_UNLESS(CanErase());

    if (AllPBuffersErased()) {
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

    Y_ABORT_UNLESS(CanErase());

    if (!GetEraseNeeded().Empty()) {
        ReadyQueue->Register(*this, IReadyQueue::EQueueType::Erase);
    }
}

bool TInflightInfo::CanErase() const
{
    return State == EState::PBufferFlushed || State == EState::PBufferDiscarded;
}

bool TInflightInfo::AllPBuffersErased() const
{
    return WriteRequested.Exclude(EraseConfirmed).Empty();
}

THostMask TInflightInfo::HostsWithUnconfirmedWrite() const
{
    return WriteRequested.Exclude(WriteConfirmed);
}

TPBufferKey TInflightInfo::GetPBufferKey() const
{
    return ReadyQueue->GetPBufferKey(*this);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
