#pragma once

#include "public.h"

#include "ddisk_state.h"
#include "hints.h"
#include "inflight_info.h"
#include "mon_model.h"
#include "range_locker.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range/block_range_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/memory/arena_std_containers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/count_size.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/public.h>

#include <library/cpp/threading/future/core/future.h>

#include <util/datetime/base.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <memory>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

class TVChunkConfig;

////////////////////////////////////////////////////////////////////////////////

// The owner of a dirty map. It runs the flush and erase work that the dirty
// map queues.
struct IDirtyMapClient
{
    virtual ~IDirtyMapClient() = default;

    // Called each time an event queues a record for flush or erase, for
    // example a PBuffer lock release, a host enabled again, the restore or a
    // belated write. Records that a flush or erase pass postpones and queues
    // again cause no call: the client retries them while they stay queued.
    virtual void OnWorkQueued() = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TBlocksDirtyMap
    : public ILockableRanges
    , public IReadyQueue
    , public IBehindMonitor
    , public TDisableCopyMove
    , public std::enable_shared_from_this<TBlocksDirtyMap>
{
public:
    enum class EEraseType
    {
        Standard,
        Belated
    };

    TBlocksDirtyMap(
        TArenaAllocatorPoolPtr arenaAllocatorPool,
        const TVChunkConfig& vChunkConfig,
        bool isTouched,
        const TDirtyMapStateProto& state,
        ui32 blockSize,
        ui16 blockCount);
    ~TBlocksDirtyMap() override;

    // Sets the client that is notified about queued work. A dirty map
    // without a client notifies nobody.
    void SetClient(IDirtyMapClientWeakPtr client);

    // Existing DDisks retain their Behind state; newly added DDisks start
    // with full Behind only when the VChunk is touched.
    void UpdateConfig(const TVChunkConfig& vChunkConfig, bool isTouched);

    void RestorePBuffer(
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        THostIndex host);

    // MakeReadHint can work with multiple locations and returns multiple
    // RangeHints
    [[nodiscard]] TReadHint MakeReadHint(TBlockRange16 range);
    [[nodiscard]] TFlushHints MakeFlushHint(size_t batchSize);
    [[nodiscard]] TEraseHints MakeEraseHint(size_t batchSize);
    [[nodiscard]] TEraseHints MakeEraseBelatedHint();

    // Registers a write as pending (lsn generated, data not in any PBuffer
    // yet) so that the cleanup bound covers it from the moment of generation.
    void RegisterInflightWrite(TPBufferKey pBufferKey, TBlockRange16 range);

    void WriteFinished(
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        TWriteHostsState hosts);
    void FlushFinished(
        THostRoute route,
        const TVector<TPBufferKey>& flushOk,
        const TVector<TPBufferKey>& flushFailed);
    void EraseFinished(
        THostIndex host,
        const TVector<TPBufferKey>& eraseOk,
        const TVector<TPBufferKey>& eraseFailed);

    // Completes outstanding writes or queues cleanup for an untracked record.
    void OnBelatedWrite(TPBufferKey pBufferKey, TWriteHostsState hosts);

    // Sets the readable prefix of one DDisk for tests.
    void SetReadablePrefixDebugOnly(THostIndex host, ui64 bytesOffset);

    // The number of DDisks that have a registry of pending flush Syncs.
    [[nodiscard]] size_t GetFlushTransportRegistryCountDebugOnly() const;
    // Checks that the flush and erase queues, the registry of pending flush
    // Syncs, the flush bits of the records and the range syncs agree. Returns
    // a description of the first disagreement, or an empty string.
    [[nodiscard]] TString CheckInvariantsDebugOnly() const;
    // Returns the first "fresh" range to be synced with data from another
    // replicas. Nullopt means that the disk is completely full of data. And you
    // can read it from anywhere.
    [[nodiscard]] std::optional<TBlockRange16> GetFreshRange(
        THostIndex host) const;
    [[nodiscard]] THostMask GetOutdatedDDisks() const;
    // See TSyncHint for details.
    // The BeginRangeSync and EndRangeSync calls must be paired.
    TSyncHint BeginRangeSync(THostIndex host, TBlockRange16 range);
    // Should be called when the range synchronization is complete or failed.
    void EndRangeSync(ui64 syncId, bool success);
    void ClearRangeSyncs(THostIndex host);

    [[nodiscard]] size_t GetHostCount() const;
    // Returns the number of in-flight write requests.
    [[nodiscard]] size_t GetInflightCount() const;
    [[nodiscard]] size_t GetFlushPendingCount() const;
    [[nodiscard]] size_t GetErasePendingCount() const;
    [[nodiscard]] size_t GetEraseBelatedCount() const;
    [[nodiscard]] ui64 GetMinFlushPendingLsn() const;
    [[nodiscard]] ui64 GetMinErasePendingLsn() const;
    [[nodiscard]] std::optional<TPBufferKey> GetSafeBarrierForErase() const;

    // ILockableRanges implementation
    void LockPBuffer(TPBufferKey pBufferKey) override;
    void UnlockPBuffer(TPBufferKey pBufferKey) override;
    TLockRangeHandle LockDDiskRange(
        TBlockRange16 range,
        THostMask mask) override;
    void UnLockDDiskRange(TLockRangeHandle handle) override;

    // IReadyQueue implementation
    TPBufferKey GetPBufferKey(const TInflightInfo& inflight) const override;
    void Register(const TInflightInfo& inflight, EQueueType queueType) override;
    void UnRegister(
        const TInflightInfo& inflight,
        EQueueType queueType) override;
    void FlushCompleted(
        const TInflightInfo& inflight,
        THostMask ddisks) override;
    void DataToPBufferAdded(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) override;
    void DataFromPBufferReleased(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) override;

    // IBehindMonitor implementation
    void OnBehindChanged() override;

    [[nodiscard]] bool NeedFlush() const;
    [[nodiscard]] bool NeedErase() const;

    // Persist
    [[nodiscard]] bool NeedPersist() const;
    // Returns no DDisk states when no DDisk needs repair.
    [[nodiscard]] TDirtyMapStateProto GetStateForPersist() const;
    // Returns the restore barrier waiting to be persisted.
    [[nodiscard]] TPBufferKey GetTargetRestoreBarrier() const;
    // Predicts the future state after applying vChunkConfig without changing
    // the current in-memory state.
    [[nodiscard]] TDirtyMapStateProto MakeFutureState(
        const TVChunkConfig& vChunkConfig,
        bool isTouched) const;
    // The state of persistGeneration with its restore barrier is committed.
    void StatePersisted(
        ui32 persistGeneration,
        TPBufferKey persistedRestoreBarrier);
    [[nodiscard]] ui32 GetCurrentGeneration() const;

    // Memory management
    void Trim();

    // Stats
    [[nodiscard]] TDirtyMapStats GetStats() const;
    [[nodiscard]] TDirtyMapHostStats GetHostStats(THostIndex host) const;
    [[nodiscard]] const TPBufferCounters& GetPBufferCounters(
        THostIndex host) const;
    [[nodiscard]] TCountAndSize GetPBuffersUsage(THostIndex host) const;

    // Debug purposes
    [[nodiscard]] TString DebugPrintPBuffers() const;
    [[nodiscard]] TString DebugPrintPBuffersUsage() const;
    [[nodiscard]] TString DebugPrintLockedDDiskRanges();
    [[nodiscard]] TString DebugPrintDDiskState() const;
    [[nodiscard]] TString DebugPrintReadyToClone() const;
    [[nodiscard]] TString DebugPrintReadyToFlush() const;
    [[nodiscard]] TString DebugPrintReadyToErase() const;
    [[nodiscard]] TString DebugPrintBehind() const;
    [[nodiscard]] TString DebugPrintBehindBrief() const;
    [[nodiscard]] TString DebugPrintInflightSync() const;

private:
    using TPBufferKeySet = TArenaSet<TPBufferKey>;
    using TInflightMap =
        TBlockRangeMap<TPBufferKey, TInflightInfo, TBlockRange16, true>;
    using TInflightDDiskReadsMap = TBlockRangeMap<
        ILockableRanges::TLockRangeHandle,
        THostMask,
        TBlockRange16>;

    struct TInfoEraseBelated
    {
        TPBufferKey PBufferKey;
        THostMask Hosts;

        bool operator<(const TInfoEraseBelated& other) const;
    };

    using TInfoEraseBelatedSet = TArenaSet<TInfoEraseBelated>;

    struct TInflightDDiskSync
    {
        THostIndex DestinationHost = InvalidHostIndex;
        NThreading::TPromise<void> SyncStartTrigger =
            NThreading::NewPromise<void>();
    };

    using TInflightDDiskSyncMap =
        TBlockRangeMap<ui64, TInflightDDiskSync, TBlockRange16>;

    // A flush Sync that was sent to a DDisk and has not completed yet. The
    // registry keeps its record key and its range; it has no other state.
    struct TInflightFlushTransport
    {
    };

    using TInflightFlushTransportMap =
        TBlockRangeMap<TPBufferKey, TInflightFlushTransport, TBlockRange16>;

    void ResizeHosts(size_t newHostCount);

    [[nodiscard]] THostMask FilterLocations(
        THostMask mask,
        TBlockRange16 range) const;

    // Create single readRangeHint for specified parameters
    [[nodiscard]] TReadRangeHint MakeReadRangeHint(
        THostMask mask,
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        ui16 offsetBlocks);

    void UpdateBehindOnFlushCompleted(
        const TInflightInfo& inflight,
        THostMask ddisks);

    [[nodiscard]] bool HasOlderUnflushedOverlap(
        TPBufferKey pBufferKey,
        TBlockRange16 range);

    [[nodiscard]] bool HasOlderOverlap(
        TPBufferKey pBufferKey,
        TBlockRange16 range);

    // Returns whether a Sync sent to the DDisk over the range is pending.
    [[nodiscard]] bool HasInflightFlush(
        THostIndex host,
        TBlockRange16 range) const;
    // Starts the range syncs of the DDisk that no pending Sync holds back any
    // more. The records that a completed Sync held back stay queued for flush
    // and need no notification.
    void StartUnblockedRangeSyncs(THostIndex host);
    // Tells the client that an event queued a record for flush or erase.
    void NotifyWorkQueued();

    [[nodiscard]] bool CheckEraseAbility(
        TBlockRange16 range,
        TInflightInfo& inflightInfo);

    void RemovePBuffer(TPBufferKey pBufferKey);
    // Raises the restore barrier target, keeping it below unflushed records.
    void MaybeAdvanceRestoreBarrier();
    // Returns whether the persisted restore barrier covers the record.
    [[nodiscard]] bool MaybeCoverByRestoreBarrier(
        TPBufferKey pBufferKey,
        TInflightInfo& inflight);
    // Removes the waiting records covered by the persisted restore barrier.
    void ForgetBelowRestoreBarrier();

    const TArenaAllocatorPoolPtr ArenaAllocatorPool;
    const IArenaAllocatorPtr ArenaAllocator;
    const ui32 BlockSize;
    const ui16 BlockCount;
    TDirtyMapStats Stats;

    THostMask DesiredDDisks;
    THostMask DisabledHosts;

    // Inflight write requests.
    TInflightMap Inflight;

    // Ranges that need to be copied to other PBuffers in order to reach a
    // quorum.
    THashSet<TPBufferKey> ReadyToClone;

    // Ranges that are written PBuffers with quorum and ready to be flushed to
    // DDisk. Using TSet for O(1) min LSN access.
    TPBufferKeySet ReadyToFlush{ArenaAllocatorPool.get()};

    // Ranges that are fully transferred to DDisk and can be erased.
    // Using TSet for O(1) min LSN access.
    TPBufferKeySet ReadyToErase{ArenaAllocatorPool.get()};

    TInfoEraseBelatedSet ReadyToEraseBelated{ArenaAllocatorPool.get()};

    // In-flight reads and the locks they create.
    ILockableRanges::TLockRangeHandle InflightDDiskReadsGenerator = 0;
    TInflightDDiskReadsMap InflightDDiskReads;

    // DDisk sync operations that are running or waiting for overlapped flushes
    // to complete in order to start execution.
    ui64 InflightDDiskSyncIdGenerator = 0;
    TInflightDDiskSyncMap InflightDDiskSyncMap;

    // Per DDisk, the flush Syncs sent to it and not completed yet. Until a
    // Sync completes, no other Sync over its range is sent to the DDisk and
    // no range sync of the DDisk starts over it. A record drops its request
    // when the DDisk gets disabled or removed, but the DDisk may still apply
    // that Sync: it stays here, and its response changes no record. A DDisk
    // has a registry only while it has pending Syncs.
    TVector<std::unique_ptr<TInflightFlushTransportMap>>
        InflightFlushTransports;

    IDirtyMapClientWeakPtr Client;

    // DDisks freshness state.
    TVector<TDDiskState> DDiskStates;
    // Changes when the behind map or the target restore barrier changes.
    ui32 StateGeneration = 0;
    // Last persisted DDisks states generation.
    ui32 PersistedStateGeneration = 0;
    // Persisted restore barrier.
    TPBufferKey RestoreBarrier;
    // Restore barrier waiting to be persisted.
    TPBufferKey TargetRestoreBarrier;

    // PBuffers space usage counters.
    TVector<TPBufferCounters> PBufferCounters;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
