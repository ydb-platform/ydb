#pragma once

#include "public.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range/pbuffer_key.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/disable_copy.h>

#include <library/cpp/threading/future/core/future.h>

#include <util/datetime/base.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// An interface for interacting with DirtyMap. It is needed to register
// ready-to-process PBuffer records and update statistics about space usage in
// PBuffers.
struct IReadyQueue
{
    enum class EQueueType
    {
        Clone,
        Flush,
        Erase,
    };

    enum class EPBufferCounter
    {
        Total,
        Locked,
    };

    virtual ~IReadyQueue() = default;

    [[nodiscard]] virtual TPBufferKey GetPBufferKey(
        const TInflightInfo& inflight) const = 0;

    // Registers a record ready for cloning, flushing, or erasing.
    // A record can only be registered in one queue. The new registration
    // deletes the old one.
    virtual void Register(
        const TInflightInfo& inflight,
        EQueueType queueType) = 0;

    // Removes the record's registration from the given queue.
    virtual void UnRegister(
        const TInflightInfo& inflight,
        EQueueType queueType) = 0;

    // Notifies that a flush request to the specified host stopped being
    // in-flight. The request may have completed successfully, failed, or been
    // dropped because the host was disabled.
    virtual void InflightFlushFinished(
        const TInflightInfo& inflight,
        THostIndex host) = 0;

    // Notifies of flushes completion to DDisks.
    virtual void FlushCompleted(
        const TInflightInfo& inflight,
        THostMask ddisks) = 0;

    // Notification about the change of byte counters in PBuffer
    virtual void DataToPBufferAdded(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) = 0;
    // Notification about the change of byte counters in PBuffer
    virtual void DataFromPBufferReleased(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TReadSource
{
    THostMask Mask;
    // PBufferKey.Lsn == 0 -> read from DDisk (Mask is the set of DDisk hosts to
    // read from).
    // PBufferKey.Lsn > 0 -> read from a PBuffer that holds this inflight record
    // (Mask is the set of PBuffer hosts that confirmed the write).
    TPBufferKey PBufferKey;

    [[nodiscard]] bool Empty() const
    {
        return Mask.Empty();
    }

    [[nodiscard]] bool OnlyDDisk() const
    {
        return PBufferKey.Lsn == 0;
    }
};

class TInflightInfo: public TDisableCopy
{
public:
    enum class EState: ui8
    {
        // The lsn is generated but the write has not been acknowledged yet.
        // Tracked only to hold the cleanup watermark; invisible to reads (a
        // concurrent read sees the pre-write data on DDisk, as before).
        PBufferPendingWrite,

        // During the recovery, an item without quorum was detected. It must be
        // copied to other PBuffers.
        // Reading will be possible only after receiving a quorum.
        PBufferIncompleteWrite,

        // Data written to PBuffers with quorum.
        // Read from any confirmed PBuffer.
        PBufferWritten,

        // Started flushing from PBuffers to DDisk.
        // Read from any confirmed PBuffer.
        PBufferFlushing,

        // Data flushed to DDisk. Erase progress is in the erase masks.
        // Read from DDisk.
        PBufferFlushed,

        // The write got no quorum: the client got an error and this record
        // will never be flushed to DDisk. The copies that did land still
        // have to be erased, the same way as after a flush.
        // Read from DDisk.
        PBufferDiscarded,

        // Erased from the PBuffers or covered by the restore barrier.
        // Reached from PBufferFlushed and from PBufferDiscarded.
        // Read from DDisk.
        PBufferErased,
    };

    TInflightInfo(
        IReadyQueue* readyQueue,
        THostMask desiredDDisks,
        THostMask disabled);

    TInflightInfo(TInflightInfo&& other) noexcept;

    ~TInflightInfo();

    // Detach from ReadyQueue. Called before parent DirtyMap destroyed.
    void Detach();

    // Instance of PBuffer record found on host during recovery.
    void RestorePBuffer(THostIndex host);

    // Transitions a pending write (see the byteCount-only constructor) to the
    // written state once a quorum of PBuffers confirmed it.
    void OnWritten(TWriteHostsState hosts);

    // The quorum was not reached and the client got an error. Confirmed
    // copies still have to be erased. A host that did not confirm is
    // finished by the restore barrier.
    void OnWriteWithoutQuorum(TWriteHostsState hosts);

    // Takes write responses that came after the client reply. A host with a
    // belated success becomes confirmed and is erased by lsn.
    void OnBelatedWrite(TWriteHostsState hosts);

    // Stops waiting for the writes still in flight to these hosts. Their
    // copies are left to the restore barrier.
    void AbandonWrites(THostMask hosts);

    [[nodiscard]] EState GetState() const;

    // The subscription is triggered when the quorum is reached.
    [[nodiscard]] NThreading::TFuture<void> GetQuorumReadyFuture();

    // The mask from which data sources can be read.
    [[nodiscard]] TReadSource ReadMask() const;

    // Returns the PBuffer source from where the data will be transferred to
    // DDisk, specified in the parameter destination. If InvalidHostIndex is
    // returned, it means that the transfer of data to destination has already
    // been requested earlier.
    [[nodiscard]] THostIndex RequestFlush(THostIndex destination);
    void ConfirmFlush(THostIndex host);
    void FlushFailed(THostIndex host);
    [[nodiscard]] THostMask GetInflightFlushes() const;

    void RequestErase(THostIndex host);
    void ConfirmErase(THostIndex host);
    void EraseFailed(THostIndex host);
    // Hosts to send an erase by lsn to: the write is confirmed, the host is
    // enabled, no erase is sent or done.
    [[nodiscard]] THostMask GetEraseNeeded() const;
    // Enabled hosts whose copy is erased by lsn: it is there, no write failed
    // and none is abandoned.
    [[nodiscard]] THostMask GetHostsErasedByLsn() const;
    // The other requested hosts: they are left to the restore barrier.
    [[nodiscard]] THostMask GetHostsErasedByBarrier() const;
    // The data of the record still has to be flushed to DDisk. A discarded
    // record is never flushed.
    [[nodiscard]] bool HasUnflushedData() const;
    [[nodiscard]] bool CanBeCoveredByRestoreBarrier() const;
    // Marks the record erased if the persisted restore barrier covers it.
    // Returns whether it did.
    [[nodiscard]] bool TryCoverByRestoreBarrier(TPBufferKey restoreBarrier);

    // Update state according to the changed configuration.
    void UpdateHosts(THostMask added, THostMask removed, THostMask disabled);

    // Sets a lock that prohibits erasing the PBuffer.
    void LockPBuffer();
    // Removes the lock that prohibits erasing the PBuffer.
    void UnlockPBuffer();

    // The generation of the DirtyMap persisted state. If a generation has been
    // assigned, it means that erasing can only be started after saving of data
    // from that or higher generation in the partition local database.
    void SetPersistGeneration(ui32 persistGeneration);
    [[nodiscard]] ui32 GetPersistGeneration() const;

    TString DebugPrint(TInstant now) const;

private:
    void ApplyBytes(
        THostIndex host,
        IReadyQueue::EPBufferCounter counter,
        bool add) const;
    void ApplyBytes(
        THostMask mask,
        IReadyQueue::EPBufferCounter counter,
        bool add) const;

    void SetState(EState newState);
    void CheckInvariants() const;

    void MaybeAdvanceToFlushed();
    void MaybeAdvanceToErased();
    void MaybeQueryErase();
    // Copies are not needed and not all erased yet. Checks only the state.
    [[nodiscard]] bool IsErasePhase() const;
    // Every requested host confirmed an erase by lsn.
    [[nodiscard]] bool AllPBuffersErasedByLsn() const;

    [[nodiscard]] TPBufferKey GetPBufferKey() const;

    // EState has 7 values, so 3 bits are enough to store it. The rest of the
    // ui32 word is given to PBuffersLockCount to maximize its capacity.
    static constexpr ui32 StateBits = 3;
    static_assert(
        static_cast<ui32>(EState::PBufferErased) < (1U << StateBits),
        "EState values do not fit into the State bit width");

    IReadyQueue* ReadyQueue = nullptr;
    TInstant StartAt;
    NThreading::TPromise<void> QuorumReadyPromise;
    ui32 PersistGeneration = 0;
    ui32 PBuffersLockCount : 32 - StateBits = 0;
    EState State: StateBits = EState::PBufferPendingWrite;

    THostMask DesiredDDisks;
    THostMask Disabled;
    // What is known about the copies of the write on the PBuffer hosts.
    TWriteHostsState WriteHosts;
    // Hosts whose writes without a response are no longer waited for.
    THostMask HostsWithAbandonedWrites;
    THostMask FlushRequested;
    THostMask FlushConfirmed;
    THostMask EraseRequested;
    THostMask EraseConfirmed;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
