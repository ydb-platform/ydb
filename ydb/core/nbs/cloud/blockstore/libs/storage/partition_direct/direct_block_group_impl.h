#pragma once

#include "public.h"

#include "dbg_connections.h"
#include "direct_block_group.h"

#include <ydb/core/nbs/cloud/blockstore/config/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/memory/arena_allocator_pool.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/thread_checker.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/dbg_counters.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/storage.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_stat.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_state.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/oracle.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/mon_model.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/ddisk_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/storage_transport.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/backoff_delay_provider.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/public.h>

#include <ydb/core/mind/bscontroller/types.h>

#include <util/generic/hash.h>

#include <array>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TDirectBlockGroup
    : public IDirectBlockGroup
    , public IHostStateController
    , public std::enable_shared_from_this<TDirectBlockGroup>
{
public:
    TDirectBlockGroup(
        IArenaAllocatorPtr arenaAllocator,
        NActors::TActorSystem* actorSystem,
        TStorageConfigPtr storageConfig,
        TExecutorPtr executor,
        const TDiskDescription& diskDescription,
        // Volume block size, distinct from the 4 KiB DDisk integrity unit.
        ui32 blockSize,
        size_t directBlockGroupIndex,
        const TVector<NKikimr::NBsController::TDDiskId>& ddisksIds,
        const TVector<NKikimr::NBsController::TDDiskId>& pbufferIds,
        const TVector<EHostHealth>& hostHealths,
        ui32 dbgConnectionsConfigGeneration,
        NTransport::TStorageTransportPtr storageTransport,
        NMonitoring::TDynamicCounterPtr counters);

    ~TDirectBlockGroup() override;

    // IDirectBlockGroup implementation

    void Register(TVChunkWeakPtr vChunk) override;
    THostIndex AllocateDDiskForPromote(const TVChunkConfig& config) override;
    void AllocateDDiskPromotion(ui32 vChunkId, THostIndex hostIndex) override;
    void CommitDDiskPromotion(const TVChunkConfig& config) override;
    THostMask SelectDDiskForDemote(THostMask candidates) const override;

    TExecutorPtr GetExecutor() override;
    TArenaAllocatorPoolPtr GetArenaAllocatorPool() override;

    ui32 GetTabletGeneration() const override;

    IOraclePtr GetOracle() override;

    void Schedule(TDuration delay, TCallback callback) override;

    std::shared_ptr<NWilson::TSpan> CreateChildSpan(
        const NWilson::TTraceId& traceId,
        TStringBuf name) override;

    NThreading::TFuture<void> Run(
        ITraceService* traceService,
        IPartitionDirectService* service) override;

    NThreading::TFuture<void> Stop() override;

    NThreading::TFuture<TDBGReadBlocksResponse> ReadBlocksFromDDisk(
        ui32 vChunkIndex,
        THostIndex hostIndex,
        TBlockRange16 range,
        const TGuardedSgList& guardedSglist,
        const NWilson::TTraceId& traceId) override;

    NThreading::TFuture<TDBGReadBlocksResponse> ReadBlocksFromPBuffer(
        ui32 vChunkIndex,
        THostIndex hostIndex,
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        const TGuardedSgList& guardedSglist,
        const NWilson::TTraceId& traceId) override;

    NThreading::TFuture<TDBGWriteBlocksResponse> WriteBlocksToDDisk(
        ui32 vChunkIndex,
        THostIndex hostIndex,
        TBlockRange16 range,
        const TGuardedSgList& guardedSglist,
        const TBlockChecksums& checksums,
        const NWilson::TTraceId& traceId) override;

    NThreading::TFuture<TDBGWriteBlocksResponse> WriteBlocksToPBuffer(
        ui32 vChunkIndex,
        THostIndex hostIndex,
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        const TGuardedSgList& guardedSglist,
        const TBlockChecksums& checksums,
        const NWilson::TTraceId& traceId) override;

    void WriteBlocksToManyPBuffers(
        ui32 vChunkIndex,
        THostIndex coordinatorHostIndex,
        THostMask hostIndexes,
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        TDuration replyTimeout,
        const TGuardedSgList& guardedSglist,
        const TBlockChecksums& checksums,
        const NWilson::TTraceId& traceId,
        TWriteBlocksToManyPBuffersCallback callback) override;

    NThreading::TFuture<TDBGFlushResponse> SyncWithPBuffer(
        ui32 vChunkIndex,
        THostIndex pbufferHostIndex,
        THostIndex ddiskHostIndex,
        const TVector<TPBufferSegment>& segments,
        const NWilson::TTraceId& traceId) override;

    NThreading::TFuture<TDBGEraseResponse> BatchEraseFromPBuffer(
        THostIndex hostIndex,
        const TEraseSegments& segments,
        const NWilson::TTraceId& traceId) override;

    NThreading::TFuture<TDBGRestoreResponse> RestoreDBGPBuffers(
        ui32 vChunkIndex) override;

    NThreading::TFuture<TListPBufferResponse> ListPBuffers(
        THostIndex hostIndex) override;

    void OnAddHostSucceeded(
        THostIndex newHostIndex,
        NKikimrBlobStorage::NDDisk::TDDiskId ddiskId,
        NKikimrBlobStorage::NDDisk::TDDiskId pbufferId,
        ui32 dbgConnectionsConfigGeneration) override;

    void OnAddHostFailed(const NProto::TError& error) override;

    void OnRemoveHostSucceeded(
        THostIndex removeIndex,
        ui32 dbgConnectionsConfigGeneration) override;

    void OnRemoveHostFailed(
        THostIndex removeIndex,
        const NProto::TError& error) override;

    TDuration TakeCopyRangeBudget(ui64 byteCount) override;

    ui32 GetNodeId(THostIndex host) const override;

    NThreading::TFuture<TDBGDumpResponse> Dump() override;

    NThreading::TFuture<TDbgSnapshot> BuildMonSnapshot(
        EDbgMonSnapshotDetail detail) const override;

    void BalanceDDisks(EDDiskBalanceStrategy strategy) override;

    NThreading::TFuture<TVChunkStatsGatherResult> GatherVChunkStats(
        EVChunkStatsDetail detail) const override;

    void PersistHostHealth(
        THostIndex hostIndex,
        EHostHealth oldHealth,
        EHostHealth newHealth) override;

    // IHostStateController implementation
    void SetHostState(
        THostIndex hostIndex,
        EHostState oldState,
        EHostState newState) override;
    TCountAndSize GetPBuffersUsage(THostIndex hostIndex) const override;
    void QueryAddHost() override;
    void QueryRemoveHost(THostIndex hostIndex) override;

private:
    friend struct TDBGFixture;
    using TEvListPersistentBufferResult =
        NKikimrBlobStorage::NDDisk::TEvListPersistentBufferResult;
    using TEvSyncResult = NKikimrBlobStorage::NDDisk::TEvSyncResult;
    using EConnectionType = NTransport::THostConnection::EConnectionType;

    [[nodiscard]] size_t GetHostCount() const;
    void AddDDiskAndPBufferConnection(
        THostIndex host,
        const NKikimr::NBsController::TDDiskId& ddiskId,
        const NKikimr::NBsController::TDDiskId& pbufferId,
        ui32 dbgConnectionsConfigGeneration);
    void DoStop();
    void DoEstablishConnections();
    void DoEstablishConnection(
        THostIndex hostIndex,
        EConnectionType connectionType);
    void OnConnectResponse(
        EConnectionType connectionType,
        THostIndex hostIndex,
        ui64 seqNo,
        const NKikimrBlobStorage::NDDisk::TEvConnectResult& result);
    void ReEstablishConnection(
        EConnectionType connectionType,
        THostIndex hostIndex);
    void OnNodeDisconnected(THostIndex hostIndex, ui32 nodeId);

    void MarkSlotDead(THostIndex slot, ui32 dbgConnectionsConfigGeneration);

    [[nodiscard]] bool HasPBufferQuorum() const;
    [[nodiscard]] bool HasLockedQuorum() const;

    [[nodiscard]] TString ValidateRemoveHost(THostIndex hostIndex) const;

    [[nodiscard]] bool IsInitialized() const
    {
        return InitialReadyPromise.HasValue();
    }

    void DoListPBuffers(THostMask hosts);
    void OnListPBufferResponse(
        ui64 requestId,
        const NThreading::TFuture<TEvListPersistentBufferResult>& future);
    void OnPBuffersListed(const TAggregatedListPBufferResponse& response);

    // Records one disk of an indirect write in the host health stats.
    void UpdateIndirectWriteHostHealth(
        THostIndex hostIndex,
        bool isCoordinator,
        TDuration executionTime,
        const NProto::TError& error);
    void OnWriteBlocksToManyPBuffersResponse(
        const NKikimrBlobStorage::NDDisk::TEvWritePersistentBuffersResult&
            response,
        THostIndex coordinatorHostIndex,
        TWriteBlocksToManyPBuffersCallback callback,
        TDuration executionTime);

    TDBGFlushResponse HandleSyncWithPBufferResponse(
        THostIndex ddiskHostIndex,
        const TEvSyncResult& response,
        size_t segmentCount);

    void OnNewPBufferKey(TPBufferKey pBufferKey);
    [[nodiscard]] std::optional<TPBufferKey> ComputeSafeBarrierForErase() const;
    void PBufferCleanup();

    void DoBarrierEraseFromPBuffer(
        THostIndex hostIndex,
        ui64 lsn,
        const NWilson::TTraceId& traceId);

    void DoRestore(
        NThreading::TPromise<TDBGRestoreResponse> promise,
        ui32 vChunkIndex);

    // Called right before a request is sent to the given host. Updates the
    // per-host inflight counter for the given operation type.
    void OnRequest(THostIndex hostIndex, EOperation operation);

    void OnResponse(
        THostIndex hostIndex,
        TDuration executionTime,
        EOperation operation,
        bool needDecreaseInflightCounters,
        const NProto::TError& error);
    void OnMultiFlushResponse(
        THostIndex pbufferHostIndex,
        THostIndex ddiskHostIndex,
        TDuration executionTime,
        const TVector<NProto::TError>& errors);

    void Thinking();
    void ScheduleOracleThinking();

    [[nodiscard]] bool IsStoppedOrBlocked() const;
    void HandleBlockedGeneration(THostIndex hostIndex, TStringBuf context);

    [[nodiscard]] TDBGDumpResponse DoDebugPrintDirtyMap() const;

    [[nodiscard]] THostMask GetBalancingAllowedHosts() const;
    [[nodiscard]] std::array<size_t, MaxHostCount> CountDDisksByHost(
        EDDiskBalanceStrategy strategy,
        THostMask allowedForBalancing) const;
    [[nodiscard]] bool IsBalancingAllowed(
        const TVChunk& vChunk,
        EDDiskBalanceStrategy strategy) const;
    void DoBalanceDDisks(EDDiskBalanceStrategy strategy);

    [[nodiscard]] TDbgSnapshot DoBuildMonSnapshot(
        EDbgMonSnapshotDetail detail) const;

    [[nodiscard]] TVChunkStatsGatherResult DoGatherVChunkStats(
        EVChunkStatsDetail detail) const;

    [[nodiscard]] TConnectionSnapshot MakeConnectionSnapshot(
        size_t hostIndex) const;

    [[nodiscard]] TString PrintHostAndNode(THostIndex host) const;

    const TArenaAllocatorPoolPtr ArenaAllocatorPool;
    NActors::TActorSystem* const ActorSystem = nullptr;
    const TStorageConfigPtr StorageConfig;
    const TExecutorPtr Executor;
    const TThreadChecker ExecutorThreadChecker{Executor};
    const ui64 TabletId;
    const ui32 TabletGeneration;
    const ui32 BlockSize;
    const size_t DirectBlockGroupIndex;
    const NTransport::TStorageTransportPtr StorageTransport;

    TLogTitle LogTitle;
    ITraceService* TraceService = nullptr;
    IPartitionDirectService* Service = nullptr;
    IDelayedSchedulerPtr DelayedScheduler;

    TDBGConnections Connections;
    TVector<TVChunkWeakPtr> VChunks;
    THashMap<ui32, THostIndex> PendingDDiskAllocations;

    std::array<ui64, MaxHostCount> LastSentBarrierByPBufferHost{};
    TOracle Oracle;
    TDirectBlockGroupCounters Counters;

    bool BlockedGenerationDetected = false;
    bool Stopped = false;
    NThreading::TPromise<void> StopPromise = NThreading::NewPromise();

    // One-shot signal of the FIRST time the locked quorum was reached. Used
    // ONLY to gate the synchronous tablet start (wait for readiness before
    // opening the endpoint). It does NOT reflect the current runtime readiness.
    NThreading::TPromise<void> InitialReadyPromise = NThreading::NewPromise();

    NThreading::TFuture<void> ActivePBufferListing;
    ui64 NextListRequestId = 0;
    THashMap<ui64, NThreading::TPromise<TListPBufferResponse>> PendingLists;
    THashMap<ui32, TDBGRestoreResponse> RestoredPBuffers;
    NThreading::TPromise<void> RestoredPBuffersPromise =
        NThreading::NewPromise();
    TBackoffDelayProvider ListRetryDelay;
};

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
