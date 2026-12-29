#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/common/pbuffer_key.h>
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

    // Registers a PBuffer key ready for cloning, flushing, or erasing.
    // A PBuffer key can only be registered in one queue. The new registration
    // deletes the old one.
    virtual void Register(TPBufferKey pBufferKey, EQueueType queueType) = 0;

    // Removes all registrations from PBufferKey.
    virtual void UnRegister(TPBufferKey pBufferKey) = 0;

    // Notification about the change of byte counters in PBuffer
    virtual void DataToPBufferAdded(
        THostIndex host,
        EPBufferCounter counter,
        size_t byteCount) = 0;
    // Notification about the change of byte counters in PBuffer
    virtual void DataFromPBufferReleased(
        THostIndex host,
        EPBufferCounter counter,
        size_t byteCount) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TReadSource
{
    THostMask Mask;
    // 0 -> read from DDisk (Mask is the set of DDisk hosts to read from).
    // >0 -> read from a PBuffer that holds the inflight write at this key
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
    enum class EState
    {
        // The pBufferKey is generated but the write has not been acknowledged
        // yet. Tracked only to hold the cleanup watermark; invisible to reads
        // (a concurrent read sees the pre-write data on DDisk, as before).
        PBufferPendingWrite,

        // During the recovery, a item without quorum was detected. It must be
        // copied to other PBuffers.
        // Reading will be possible only after receiving a quorum.
        PBufferIncompleteWrite,

        // Data written to PBuffers with quorum.
        // Read from any confirmed PBuffer.
        PBufferWritten,

        // Started flushing from PBuffers to DDisk.
        // Read from any confirmed PBuffer.
        PBufferFlushing,

        // Data flushed to DDisk.
        // Read from DDisk.
        PBufferFlushed,

        // The data is now being erasing from the PBuffers.
        // Read from DDisk.
        PBufferErasing,

        // The data is erased from the PBuffers.
        // Read from DDisk.
        PBufferErased,
    };

    TInflightInfo(
        IReadyQueue* readyQueues,
        TPBufferKey pBufferKey,
        size_t byteCount,
        THostIndex host);

    // Pending write: pBufferKey is generated but data is not in any PBuffer
    // yet. ReadMask is empty (reads wait on the quorum future) and the write is
    // not flushable. Call OnWritten once a quorum of PBuffers confirms the
    // write.
    TInflightInfo(
        IReadyQueue* readyQueue,
        TPBufferKey pBufferKey,
        size_t byteCount);

    TInflightInfo(TInflightInfo&& other) noexcept;

    ~TInflightInfo();

    // Detach from ReadyQueue.
    void Detach();

    void RestorePBuffer(THostIndex host);

    // Transitions a pending write (see the byteCount-only constructor) to the
    // written state once a quorum of PBuffers confirmed it.
    void OnWritten(THostMask writeRequested, THostMask writeConfirmed);

    [[nodiscard]] EState GetState() const;

    // The subscription is triggered when the quorum is reached.
    [[nodiscard]] NThreading::TFuture<void> GetQuorumReadyFuture();

    // The mask from which data sources can be read.
    [[nodiscard]] TReadSource ReadMask() const;

    // Returns the PBuffer source from where the data will be transferred to
    // DDisk, specified in the parameter destination. If InvalidHostIndex is
    // returned, it means that the transfer of data to destination has already
    // been requested earlier.
    [[nodiscard]] THostIndex RequestFlush(
        THostIndex destination,
        THostMask disabledHosts);
    void ConfirmFlush(THostIndex host);
    void FlushFailed(THostIndex host);
    [[nodiscard]] THostMask GetRequestedFlushes() const;

    void RequestErase(THostIndex host);
    // Returns true when all erases confirmed.
    [[nodiscard]] bool ConfirmErase(THostIndex host);
    void EraseFailed(THostIndex host);
    // Hosts where a write was requested but erase is not yet
    // requested/confirmed.
    [[nodiscard]] THostMask GetEraseNeeded() const;

    // Skip removed hosts flushing and erase. Update state.
    void RemoveHosts(THostMask removed);

    // Sets a lock that prohibits erasing the PBuffer.
    void LockPBuffer();
    // Removes the lock that prohibits erasing the PBuffer.
    void UnlockPBuffer();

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

    EState State;

    IReadyQueue* ReadyQueue = nullptr;
    TPBufferKey PBufferKey;
    size_t ByteCount = 0;
    TInstant StartAt;
    size_t PBuffersLockCount = 0;
    NThreading::TPromise<void> QuorumReadyPromise;

    THostMask WriteRequested;
    THostMask WriteConfirmed;
    THostMask FlushDesired;
    THostMask FlushRequested;
    THostMask FlushConfirmed;
    THostMask EraseRequested;
    THostMask EraseConfirmed;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
