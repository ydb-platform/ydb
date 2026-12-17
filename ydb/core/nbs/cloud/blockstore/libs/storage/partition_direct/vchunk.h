#pragma once

#include "public.h"

#include "ddisk_data_copier.h"
#include "erase_request.h"
#include "flush_request.h"
#include "write_request_bundle.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/memory/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/thread_checker.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/trace_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/vchunk_stats.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_state.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/mon_model.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/public.h>

#include <ydb/library/wilson_ids/wilson.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// Owns I/O, synchronization, configuration, and DirtyMap state for one VChunk.
//
// Persistence invariants:
// - At most one config or DirtyMap persist is in flight; queued configs take
//   priority over DirtyMap-only persists.
// - A config is persisted atomically with its predicted DirtyMap state and is
//   applied in memory only after a successful persist. The initial Behind of a
//   newly promoted DDisk is included in that prediction.
// - DirtyMap-only persists leave the config unchanged. Behind changes not
//   covered by a config snapshot advance StateGeneration and are persisted by
//   a later request.
// - PersistedStateGeneration advances and PersistedFreshDDisks changes only
//   after a successful persist.
// - The touched marker is persisted independently.
class TVChunk
    : public IWriteClient
    , public IRangeSyncClient
    , public IDirtyMapClient
    , public std::enable_shared_from_this<TVChunk>
{
public:
    TVChunk(
        NActors::TActorSystem* actorSystem,
        ITraceService* traceService,
        IPartitionDirectService* partitionDirectService,
        const TDiskDescription& diskDescription,
        const TVChunkConfig& vChunkConfig,
        bool touched,
        const TDirtyMapStateProto& dirtyMapState,
        IDirectBlockGroupPtr directBlockGroup,
        ui32 syncRequestsBatchSize,
        // Volume block size, distinct from the 4 KiB DDisk integrity unit.
        ui32 blockSize,
        ui64 vChunkSize);

    ~TVChunk() override;

    void Start();
    NThreading::TFuture<void> Stop();

    NThreading::TFuture<TReadBlocksLocalResponse> ReadBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<TReadBlocksLocalRequest> request,
        const NWilson::TTraceId& traceId);

    NThreading::TFuture<TWriteBlocksLocalResponse> WriteBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<TWriteBlocksLocalRequest> request,
        const NWilson::TTraceId& traceId);

    void SetHostState(THostIndex hostIndex, EHostState state);

    // Receives the source and target hosts for a DDisk move.
    void BalanceDDisks(THostIndex sourceHost, THostIndex targetHost);

    // Reports whether this vchunk has been touched.
    [[nodiscard]] bool IsTouched() const;

    // If the current count of hosts in the config is less than the desired
    // host count, update the config and persist it in the tablet.
    void UpdateHostCount(size_t newHostCount);

    [[nodiscard]] const TVChunkConfig& GetConfig() const;
    [[nodiscard]] THostMask GetHealthyDDisks() const;
    [[nodiscard]] TExecutorPtr GetExecutor() const;
    [[nodiscard]] TCountAndSize GetPBuffersUsage(THostIndex hostIndex) const;
    // This vchunk's contribution to the tablet-wide cleanup watermark: the
    // smallest record id still held in PBuffers, or nullopt when nothing is
    // inflight. Until the dirty map is restored it returns the zero record id
    // (the blocking bound), so the cleanup cannot erase records that are not
    // accounted for yet.
    // Must run on the executor thread.
    [[nodiscard]] std::optional<TPBufferKey> GetSafeBarrierForErase() const;

    [[nodiscard]] TString DebugPrintDirtyMap();
    [[nodiscard]] TDirtyMapStats GetDirtyMapStats() const;
    [[nodiscard]] TDirtyMapHostStats GetDirtyMapHostStats(
        THostIndex hostIndex) const;

    // Snapshot for the mon page. Must run on the executor thread.
    [[nodiscard]] TVChunkSnapshot BuildMonSnapshot();

    // Current request stats of this vchunk. Must run on the executor thread.
    [[nodiscard]] const TVChunkStats& GetStats() const;

    // IWriteClient implementation
    void OnWriteBlocksResponse(
        std::shared_ptr<TWriteRequestBundle> bundle,
        const TWriteRequestResponse& response) override;
    void OnBelatedWriteBlocksResponse(
        std::shared_ptr<TWriteRequestBundle> bundle,
        TWriteHostsState hosts) override;

    // IRangeSyncClient implementation
    [[nodiscard]] std::optional<TBlockRange16> GetFreshRange(
        THostIndex host) const override;
    [[nodiscard]] TReadHint MakeReadHint(TBlockRange16 range) override;
    [[nodiscard]] TRangeLock MakeDDiskRangeLock(
        TBlockRange16 range,
        THostMask mask) override;
    TSyncHint BeginRangeSync(THostIndex host, TBlockRange16 range) override;
    void EndRangeSync(ui64 syncId, bool success) override;
    void OnCopyProgress(ui64 totalBytes) override;

    // IDirtyMapClient implementation
    void OnWorkQueued() override;

private:
    friend struct TBaseFixture;

    enum class ETouchedState
    {
        // No writes to the VChunk's DDisks have been observed.
        NotTouched,
        // A write was observed and the touched marker is being persisted.
        Persisting,
        // The touched marker was successfully persisted.
        Persisted
    };

    using TPrepareConfigFunc = std::function<TVChunkConfig()>;

    struct TPendingVChunkConfig
    {
        TPrepareConfigFunc PrepareConfig;
        TString Message;
    };

    void UpdateDirtyMap(const TDBGRestoreResponse& response);

    void DoStart();
    void DoStop();
    void OnStopped();

    void DoReadBlocksLocal(
        TTracedPromise<TReadBlocksLocalResponse> promise,
        TBlockRange16 vchunkRange,
        TCallContextPtr callContext,
        std::shared_ptr<TReadBlocksLocalRequest> request,
        std::shared_ptr<NWilson::TSpan> span);
    void OnReadBlocksResponse(const IReadRequestExecutor::TResponse& response);

    void DoWriteBlocksLocal(std::shared_ptr<TWriteRequestBundle> bundle);
    void DoFlush(bool force);
    // Handles TFlushRequestExecutor::GetFuture(). Accounts the reply of a
    // flush request, which may come on its timeout. It must not change the
    // dirty map: the DDisk may still apply the Sync.
    void OnFlushReply(const TFlushRequestExecutor::TResponse& response);
    // Handles TFlushRequestExecutor::GetTransportFuture(). Applies the result
    // of a completed flush transport request to the dirty map.
    void OnFlushTransportCompleted(
        const TFlushRequestExecutor::TResponse& response);

    void DoErase(bool force, TBlocksDirtyMap::EEraseType eraseType);
    void OnEraseResponse(const TEraseRequestExecutor::TResponse& response);
    void OnEraseBelatedResponse(
        const TEraseRequestExecutor::TResponse& response);

    void MaybeStartPersist();
    void DoPersistDirtyMap();
    void OnDirtyMapPersisted(
        ui32 stateGeneration,
        THostMask freshDDisks,
        TPBufferKey restoreBarrier);

    // VDisk touch state.
    void Touch();
    void DoPersistTouched();
    void OnTouchedPersisted();

    void ScheduleCleaningUp();
    void CleaningUp();

    void UpdatePendingCounters();

    // Persists newConfig to the partition's local DB. The in-memory config is
    // unchanged; the new value applies after config persisted.
    void UpdateConfig(TPrepareConfigFunc prepareConfig, TString message);
    void PersistNextPendingConfig();
    void OnConfigPersisted(
        const TVChunkConfig& config,
        const TString& message,
        ui32 stateGeneration,
        THostMask freshDDisks,
        TPBufferKey restoreBarrier);
    void ApplyConfig(const TVChunkConfig& newConfig, const TString& message);

    TVChunkConfig PrepareNewConfig(
        THostIndex hostIndex,
        EHostState state) const;

    void OnCopierStopped(
        THostIndex hostIndex,
        TDDiskDataCopier::EResult result);
    void OnCopyComplete(THostIndex hostIndex, TDDiskDataCopier::EResult result);
    void DemoteIfNeeded();
    void DemoteUnavailableHostsIfNeeded();
    void DemoteUnnecessaryHostsIfNeeded();
    [[nodiscard]] THostMask GetDDisksFromUnavailableHostsForDemote() const;
    [[nodiscard]] THostMask GetUnnecessaryDDisksForDemote() const;

    // Waits for the initial DirtyMap or for the stop, whichever comes first.
    void WaitForDirtyMapReady();

    [[nodiscard]] TString PrintHostAndNode(THostIndex host) const;
    [[nodiscard]] TString PrintInflight() const;

    NActors::TActorSystem* const ActorSystem = nullptr;
    ITraceService* const TraceService = nullptr;
    IPartitionDirectService* const PartitionDirectService = nullptr;
    const TDiskDescription DiskDescription;
    const TExecutorPtr Executor;
    const TThreadChecker ExecutorThreadChecker{Executor};
    const IDirectBlockGroupPtr DirectBlockGroup;
    const ui32 BlockSize;
    const ui16 BlocksCount;
    const ui32 SyncRequestsBatchSize;

    TLogTitle LogTitle;
    TVChunkConfig VChunkConfig;
    TList<TPendingVChunkConfig> PendingVChunkConfigs;
    THostIndex BalanceSourceHost = InvalidHostIndex;
    ETouchedState TouchedState = ETouchedState::NotTouched;
    TBlocksDirtyMapPtr BlocksDirtyMap;
    THostMask PersistedFreshDDisks;
    // One-shot signal of the INITIAL DirtyMap assembly at tablet start.
    NThreading::TPromise<void> DirtyMapReady = NThreading::NewPromise();
    // Wakes IO waiting for DirtyMapReady without marking the dirty map ready.
    NThreading::TPromise<void> StopRequested = NThreading::NewPromise();
    TMap<THostIndex, TDDiskDataCopierPtr> Copiers;

    size_t InflightWritesCount = 0;
    size_t InflightFlushesCount = 0;
    bool CleaningUpScheduled = false;
    bool Stopped = false;
    bool Persisting = false;

    TVector<IRequestExecutorWeakPtr> Inflight;

    TVChunkStats Stats;

    NThreading::TPromise<void> StopPromise = NThreading::NewPromise();
};

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
