#pragma once

#include "direct_block_group.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/oracle.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

struct TOracleMock: public IOracle
{
    TDuration ReadHedgingDelay;
    TDuration ReadRequestTimeout;
    TDuration WriteHedgingDelay;
    TDuration WriteRequestTimeout;
    TDuration PBufferReplyTimeout;
    EWriteMode WriteMode = EWriteMode::DirectWrite;
    TDuration FlushRequestCooldown;
    TDuration FlushRequestTimeout;
    TDuration EraseRequestTimeout;
    TVector<THostStat> HostStatistics;

    void OnRequestStarted(
        THostIndex hostIndex,
        EOperation operation,
        TInstant now) override;
    void OnRequestSucceeded(
        THostIndex hostIndex,
        EOperation operation,
        TInstant now,
        TDuration executionTime) override;
    void OnRequestFailed(
        THostIndex hostIndex,
        EOperation operation,
        TInstant now) override;
    void OnRequestCancelled(
        THostIndex hostIndex,
        EOperation operation,
        TInstant now) override;

    void OnDDiskDisconnected(THostIndex hostIndex, TInstant now) override;
    void OnDDiskConnected(THostIndex hostIndex, TInstant now) override;
    void OnDDiskBroken(THostIndex hostIndex) override;
    void OnHostRemoved(THostIndex hostIndex) override;

    TDuration GetHostReconnectDelay(THostIndex hostIndex) override;
    void OnPBufferConnected(THostIndex hostIndex) override;
    TDuration GetPBufferReconnectDelay(THostIndex hostIndex) override;

    [[nodiscard]] THostIndex SelectBestPBufferHost(
        THostMask hosts,
        EOperation operation) const override;

    [[nodiscard]] TDuration GetReadHedgingDelay(
        THostIndex host,
        EDataLocation dataLocation) const override;
    [[nodiscard]] TDuration GetReadRequestTimeout() const override;

    [[nodiscard]] EWriteMode GetWriteMode() const override;
    [[nodiscard]] TDuration GetWriteHedgingDelay(
        THostMask hosts,
        bool indirect) const override;
    [[nodiscard]] TDuration GetWriteRequestTimeout() const override;
    [[nodiscard]] TDuration GetIndirectWriteReplyTimeout() const override;

    [[nodiscard]] TDuration GetFlushRequestCooldown(
        THostMask hosts) const override;
    [[nodiscard]] TDuration GetFlushRequestTimeout() const override;

    [[nodiscard]] TDuration GetEraseRequestTimeout() const override;

    [[nodiscard]] const THostStat& GetHostStatistics(
        THostIndex hostIndex) const override;
    [[nodiscard]] TString Dump() const override;
};

class TDirectBlockGroupMock: public IDirectBlockGroup
{
public:
    using TScheduleHandler =
        std::function<void(TDuration delay, TCallback callback)>;

    using TReadBlocksFromDDiskHandler =
        std::function<NThreading::TFuture<TDBGReadBlocksResponse>(
            ui32 vChunkIndex,
            THostIndex hostIndex,
            TBlockRange16 range,
            const TGuardedSgList& guardedSglist,
            const NWilson::TTraceId& traceId)>;
    using TReadBlocksFromPBufferHandler =
        std::function<NThreading::TFuture<TDBGReadBlocksResponse>(
            ui32 vChunkIndex,
            THostIndex hostIndex,
            TPBufferKey pBufferKey,
            TBlockRange16 range,
            const TGuardedSgList& guardedSglist,
            const NWilson::TTraceId& traceId)>;
    using TWriteBlocksToDDiskHandler =
        std::function<NThreading::TFuture<TDBGWriteBlocksResponse>(
            ui32 vChunkIndex,
            THostIndex hostIndex,
            TBlockRange16 range,
            const TGuardedSgList& guardedSglist,
            const TBlockChecksums& checksums,
            const NWilson::TTraceId& traceId)>;
    using TWriteBlocksToPBufferHandler =
        std::function<NThreading::TFuture<TDBGWriteBlocksResponse>(
            ui32 vChunkIndex,
            THostIndex hostIndex,
            TPBufferKey pBufferKey,
            TBlockRange16 range,
            const TGuardedSgList& guardedSglist,
            const TBlockChecksums& checksums,
            const NWilson::TTraceId& traceId)>;
    using TWriteBlocksToManyPBuffersHandler = std::function<void(
        ui32 vChunkIndex,
        THostIndex coordinatorHostIndex,
        THostMask hostIndexes,
        TPBufferKey pBufferKey,
        TBlockRange16 range,
        TDuration replyTimeout,
        const TGuardedSgList& guardedSglist,
        const TBlockChecksums& checksums,
        const NWilson::TTraceId& traceId,
        TWriteBlocksToManyPBuffersCallback callback)>;
    using TSyncWithPBufferHandler =
        std::function<NThreading::TFuture<TDBGFlushResponse>(
            ui32 vChunkIndex,
            THostIndex pbufferHostIndex,
            THostIndex ddiskHostIndex,
            const TVector<TPBufferSegment>& segments,
            const NWilson::TTraceId& traceId)>;
    using TBatchEraseFromPBufferHandler =
        std::function<NThreading::TFuture<TDBGEraseResponse>(
            THostIndex hostIndex,
            const TEraseSegments& segments,
            const NWilson::TTraceId& traceId)>;
    using TDBGRestoreHandler =
        std::function<NThreading::TFuture<TDBGRestoreResponse>(
            ui32 vChunkIndex)>;
    using TListPBuffersHandler =
        std::function<NThreading::TFuture<TListPBufferResponse>(
            THostIndex hostIndex)>;

    using TDBGDumpHandler =
        std::function<NThreading::TFuture<TDBGDumpResponse>()>;

    using TOnAddHostSucceededHandler = std::function<void(
        THostIndex newHostIndex,
        NKikimrBlobStorage::NDDisk::TDDiskId ddiskId,
        NKikimrBlobStorage::NDDisk::TDDiskId pbufferId,
        ui32 dbgConnectionsConfigGeneration)>;
    using TOnAddHostFailedHandler =
        std::function<void(const NProto::TError& error)>;
    using TTakeCopyRangeBudgetHandler =
        std::function<TDuration(ui64 byteCount)>;

    using TOnRemoveHostSucceededHandler = std::function<
        void(THostIndex removeIndex, ui32 dbgConnectionsConfigGeneration)>;
    using TOnRemoveHostFailedHandler = std::function<
        void(THostIndex removeIndex, const NProto::TError& error)>;

    TExecutorPtr Executor;
    TOracleMock Oracle;
    TScheduleHandler ScheduleHandler;
    TReadBlocksFromDDiskHandler ReadBlocksFromDDiskHandler;
    TReadBlocksFromPBufferHandler ReadBlocksFromPBufferHandler;
    TWriteBlocksToDDiskHandler WriteBlocksToDDiskHandler;
    TWriteBlocksToPBufferHandler WriteBlocksToPBufferHandler;
    TWriteBlocksToManyPBuffersHandler WriteBlocksToManyPBuffersHandler;

    // Checksums of the last WriteBlocksToDDisk, WriteBlocksToPBuffer or
    // WriteBlocksToManyPBuffers call.
    TBlockChecksums LastWriteChecksums;
    TSyncWithPBufferHandler SyncWithPBufferHandler;
    TBatchEraseFromPBufferHandler BatchEraseFromPBufferHandler;
    TDBGRestoreHandler RestoreDBGPBuffersHandler;
    TListPBuffersHandler ListPBuffersHandler;
    TDBGDumpHandler DumpHandler;
    TOnAddHostSucceededHandler OnAddHostSucceededHandler;
    TOnAddHostFailedHandler OnAddHostFailedHandler;
    TOnRemoveHostSucceededHandler OnRemoveHostSucceededHandler;
    TOnRemoveHostFailedHandler OnRemoveHostFailedHandler;
    TTakeCopyRangeBudgetHandler TakeCopyRangeBudgetHandler;
    std::function<void(EDDiskBalanceStrategy)> BalanceDDisksHandler;
    std::function<void(THostIndex)> RequestRemoveHostHandler;

    TVector<TVChunkWeakPtr> VChunks;
    THashMap<ui32, THostIndex> PendingDDiskAllocations;
    TArenaAllocatorPoolPtr ArenaAllocatorPool;

    TDirectBlockGroupMock();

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
        THostIndex pbufferHostIndex,   // source host
        THostIndex ddiskHostIndex,     // destination host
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
    NKikimr::NBsController::TDDiskId GetDDiskId(THostIndex host) const override;

    NThreading::TFuture<TDBGDumpResponse> Dump() override;

    NThreading::TFuture<TDbgSnapshot> BuildMonSnapshot(
        EDbgMonSnapshotDetail detail) const override;

    void BalanceDDisks(EDDiskBalanceStrategy strategy) override;

    void RequestRemoveHost(THostIndex hostIndex) override;

    NThreading::TFuture<TVChunkStatsGatherResult> GatherVChunkStats(
        EVChunkStatsDetail detail) const override;
};

using TDirectBlockGroupMockPtr = std::shared_ptr<TDirectBlockGroupMock>;

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
