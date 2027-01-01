#pragma once

#include "public.h"

#include "request_executor.h"
#include "write_request_bundle.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/config/protos/storage.pb.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/direct_block_group.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/wilson/wilson_span.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TWriteRequestExecutor
    : public IRequestExecutor
    , public std::enable_shared_from_this<TWriteRequestExecutor>
{
public:
    TWriteRequestExecutor(
        NActors::TActorSystem* actorSystem,
        const TLogTitle& logTitle,
        const TVChunkConfig& vChunkConfig,
        IDirectBlockGroupPtr directBlockGroup,
        std::shared_ptr<TWriteRequestBundle> bundle);

    ~TWriteRequestExecutor() override;

    // Implementation of IRequestExecutor
    void Run() override;
    TString Print() override;

private:
    void SendIndirectWriteRequest(THostMask hosts);
    void OnIndirectWriteResponse(
        const TDBGWriteBlocksToManyPBuffersResponse& response);
    void MaybeSendAdditionalDirectWrites();
    void SendDirectWriteRequestsToDesired(size_t count);
    void SendDirectWriteRequestsToHandoffs(size_t count);
    void SendDirectWriteRequest(THostIndex host);
    void OnDirectWriteResponse(
        THostIndex host,
        const TDBGWriteBlocksResponse& response,
        std::shared_ptr<NWilson::TSpan> span);

    // Sends one direct write in place of a failed one, or replies when the
    // quorum is unreachable. Does nothing after the reply.
    void MaybeSendReplacementDirectWrite(const NProto::TError& error);
    void MaybeReplyOrNotifyBelated(THostMask answeredNow);
    void Reply(NProto::TError error);
    // Reports hosts whose last write request answered in this response.
    void NotifyBelated(THostMask answeredNow);
    // Reports hosts whose writes are still in flight at the request timeout.
    void NotifyAbandoned();

    void ScheduleHedging(TDuration hedgingDelay);
    void ScheduleRequestTimeout();
    void OnHedgingTimeout();
    void OnRequestTimeout();

    [[nodiscard]] bool IsQuorumReached() const;
    [[nodiscard]] bool IsQuorumReachable() const;
    [[nodiscard]] size_t GetQuorumDeficit() const;
    [[nodiscard]] THostMask GetRunningDirectWrites() const;
    // Returns hosts with no direct or indirect write request in flight.
    [[nodiscard]] THostMask GetFullyAnsweredHosts() const;
    // Returns what is known about the hosts of the write as of now.
    [[nodiscard]] TWriteHostsState GetHostsState() const;

    TString ExtendedDebugState() const;
    TString PrintHostAndNode(THostIndex host) const;

    NActors::TActorSystem* ActorSystem;
    const EWriteMode WriteMode;
    const TChildLogTitle LogTitle;
    const TVChunkConfig VChunkConfig;
    const IDirectBlockGroupPtr DirectBlockGroup;
    const TWriteRequestBundlePtr Bundle;
    const TDuration RequestTimeout;
    const TDuration IndirectWriteReplyTimeout;

    TInstant StartAt;
    THostMask IndirectCoordinator;
    THostMask RequestedIndirectWrites;
    THostMask RequestedDirectWrites;
    THostMask AnsweredIndirectWrites;
    THostMask AnsweredDirectWrites;
    THostMask CompletedWrites;
    THostMask FailedWrites;
    // Hosts with at least one error answer.
    THostMask UncertainWrites;
    bool IsReplied = false;
};

using TWriteRequestExecutorPtr = std::shared_ptr<TWriteRequestExecutor>;

////////////////////////////////////////////////////////////////////////////////

// Creates a write executor. The bundle must already have PBufferKey set.
TWriteRequestExecutorPtr CreateWriteRequestExecutor(
    NActors::TActorSystem* const actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    std::shared_ptr<TWriteRequestBundle> bundle);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
