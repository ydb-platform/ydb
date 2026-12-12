#pragma once

#include "direct_block_group.h"
#include "read_request_executor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/backoff_delay_provider.h>

#include <library/cpp/threading/future/core/future.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

struct IRangeSyncClient
{
    virtual ~IRangeSyncClient() = default;

    [[nodiscard]] virtual std::optional<TBlockRange16> GetFreshRange(
        THostIndex host) const = 0;
    [[nodiscard]] virtual TReadHint MakeReadHint(TBlockRange16 range) = 0;
    [[nodiscard]] virtual TRangeLock MakeDDiskRangeLock(
        TBlockRange16 range,
        THostMask mask) = 0;
    virtual TSyncHint BeginRangeSync(THostIndex host, TBlockRange16 range) = 0;
    virtual void EndRangeSync(ui64 syncId, bool success) = 0;
    virtual void OnCopyProgress(ui64 totalBytes) = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TDDiskDataCopier: public std::enable_shared_from_this<TDDiskDataCopier>
{
public:
    enum class EResult
    {
        Ok,
        Error,
        Interrupted,
    };

    enum class EStopMode
    {
        FinishRange,    // Finish copying a range already being read or written.
        DiscardRange,   // The target changed. Drain submitted I/O only.
    };

    enum class EState
    {
        Stopped,
        Stopping,
        Discarding,   // Waiting for the last response for the obsolete range.
        Running,
        Waiting,   // No transport request has been submitted for this range.
    };

    TDDiskDataCopier(
        NActors::TActorSystem* actorSystem,
        ITraceService* traceService,
        IPartitionDirectService* partitionDirectService,
        const TDiskDescription& diskDescription,
        const TVChunkConfig& vChunkConfig,
        IDirectBlockGroupPtr directBlockGroup,
        IRangeSyncClient* client,
        THostIndex destination);

    // Starts processing at the first range in DirtyMap's Behind field.
    NThreading::TFuture<EResult> Start();
    // Stops processing. After stopping, the processing can be started again.
    NThreading::TFuture<EResult> Stop(EStopMode mode = EStopMode::FinishRange);

    [[nodiscard]] ui64 GetBytesCopied() const;

private:
    struct TCopyRangeRequestState;
    using TCopyRangeRequestStatePtr = std::shared_ptr<TCopyRangeRequestState>;

    std::optional<TBlockRange16> GetFreshRange() const;
    NWilson::TSpan CreateSpan(TBlockRange16 range) const;
    void StartCopyRange();
    void CopyRange(
        TDuration timeWaitBeforeExecution,
        ui64 syncId,
        TBlockRange16 range);
    void OnRangeRead(
        TCopyRangeRequestStatePtr copyRangeState,
        const IReadRequestExecutor::TResponse& response);
    void OnRangeWritten(
        TCopyRangeRequestStatePtr copyRangeState,
        const TDBGWriteBlocksResponse& response);
    // Returns true if this range can advance after the transport reply.
    bool OnRangeIOCompleted(
        const TCopyRangeRequestState& range,
        const NProto::TError& error,
        const char* operation);
    NThreading::TFuture<EResult> FinishRun(EResult result);
    void ScheduleStartCopyRange(TDuration delay);

    NActors::TActorSystem* const ActorSystem = nullptr;
    ITraceService* const TraceService = nullptr;
    const TVChunkConfig VChunkConfig;
    const TVolumeConfigPtr VolumeConfig;
    const IDirectBlockGroupPtr DirectBlockGroup;
    const THostIndex Destination;
    IRangeSyncClient* const Client = nullptr;

    TLogTitle LogTitle;
    EState State = EState::Stopped;
    // A range reserved while waiting for a flush or for the bandwidth budget.
    std::optional<ui64> PendingSyncId;
    TBackoffDelayProvider BackoffDelayProvider;
    NThreading::TPromise<EResult> Complete;
    ui64 BytesCopied = 0;
    ui64 BytesCopiedSinceLastProgress = 0;
};

using TDDiskDataCopierPtr = std::shared_ptr<TDDiskDataCopier>;

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
