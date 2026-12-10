#include "write_request.h"

#include "direct_block_group.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/trace_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/oracle.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/format.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/string/cast.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr auto SlowRequestTime = TDuration::Seconds(1);

////////////////////////////////////////////////////////////////////////////////

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TWriteRequestExecutor::TWriteRequestExecutor(
    NActors::TActorSystem* actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    std::shared_ptr<TWriteRequestBundle> bundle)
    : ActorSystem(actorSystem)
    , WriteMode(directBlockGroup->GetOracle()->GetWriteMode())
    , LogTitle(logTitle.GetChildWithTags(
          GetCycleCount(),
          {{"t", ToString(WriteMode)},
           {"pBufferKey", bundle->GetPBufferKey().Print()},
           {"r", bundle->GetRange().Print()},
           {"rv", bundle->GetVChunkRange().Print()}}))
    , VChunkConfig(vChunkConfig)
    , DirectBlockGroup(std::move(directBlockGroup))
    , Bundle(std::move(bundle))
    , RequestTimeout(DirectBlockGroup->GetOracle()->GetWriteRequestTimeout())
    , IndirectWriteReplyTimeout(
          DirectBlockGroup->GetOracle()->GetIndirectWriteReplyTimeout())
{}

TWriteRequestExecutor::~TWriteRequestExecutor()
{
    if (!IsReplied) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Reply not sent. %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str());

        Y_ABORT_UNLESS(false);
    }
}

void TWriteRequestExecutor::Run()
{
    StartAt = TInstant::Now();
    Bundle->GetSpan().Event("Run");

    const auto hosts = VChunkConfig.GetDesiredPBuffers();
    if (hosts.Count() < QuorumDirectBlockGroupHostCount) {
        Reply(MakeError(E_REJECTED, "Not enough PBuffer hosts"));
        return;
    }

    ScheduleRequestTimeout();
    ScheduleHedging(DirectBlockGroup->GetOracle()->GetWriteHedgingDelay(
        hosts,
        WriteMode == EWriteMode::IndirectWrite));

    switch (WriteMode) {
        case EWriteMode::IndirectWrite: {
            SendIndirectWriteRequest(hosts);
            break;
        }
        case EWriteMode::DirectWrite: {
            for (auto host: hosts) {
                SendDirectWriteRequest(host);
            }
            break;
        }
    }
}

TString TWriteRequestExecutor::Print()
{
    TStringBuilder result;
    result << LogTitle.GetWithTime() << " " << ExtendedDebugState() << " "
           << (IsReplied ? "Replied" : "Not replied");

    return result;
}

void TWriteRequestExecutor::SendIndirectWriteRequest(THostMask hosts)
{
    RequestedIndirectWrites = hosts;

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s SendIndirectWriteRequest %s",
        LogTitle.GetWithTime().c_str(),
        RequestedIndirectWrites.Print().c_str());

    auto coordinator = DirectBlockGroup->GetOracle()->SelectBestPBufferHost(
        hosts,
        EOperation::WriteToManyPBuffers);
    IndirectCoordinator.Set(coordinator);

    DirectBlockGroup->WriteBlocksToManyPBuffers(
        VChunkConfig.GetVChunkIndex(),
        coordinator,
        hosts,
        Bundle->GetPBufferKey(),
        Bundle->GetVChunkRange(),
        IndirectWriteReplyTimeout,
        Bundle->GetSgList(),
        Bundle->GetChecksums(),
        Bundle->GetSpan().GetTraceId(),
        [self = shared_from_this()]   //
        (const TDBGWriteBlocksToManyPBuffersResponse& response)
        {
            self->OnIndirectWriteResponse(response);   //
        });
}

void TWriteRequestExecutor::OnIndirectWriteResponse(
    const TDBGWriteBlocksToManyPBuffersResponse& response)
{
    THostMask answeredNow;
    for (const auto& pbufferResponse: response.Responses) {
        const auto host = pbufferResponse.HostIndex;
        answeredNow.Set(host);
        AnsweredIndirectWrites.Set(host);

        // The disk did not fail itself, so a direct write may still land.
        if (IsCoordinatorFailedError(pbufferResponse.Error)) {
            UncertainWrites.Set(host);
            continue;
        }

        if (!HasError(pbufferResponse.Error)) {
            LOG_DEBUG(
                *ActorSystem,
                NKikimrServices::NBS_PARTITION,
                "%s OnIndirectWriteResponse %s OK",
                LogTitle.GetWithTime().c_str(),
                PrintHostAndNode(host).c_str());

            CompletedWrites.Set(host);
        } else {
            LOG_WARN(
                *ActorSystem,
                NKikimrServices::NBS_PARTITION,
                "%s OnIndirectWriteResponse %s %s",
                LogTitle.GetWithTime().c_str(),
                PrintHostAndNode(host).c_str(),
                FormatError(pbufferResponse.Error).Quote().c_str());

            FailedWrites.Set(host);
            UncertainWrites.Set(host);
        }
    }

    MaybeReplyOrNotifyBelated(answeredNow);
    MaybeSendAdditionalDirectWrites();
}

void TWriteRequestExecutor::MaybeSendAdditionalDirectWrites()
{
    if (IsReplied) {
        return;
    }

    LOG_TRACE(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s MaybeSendAdditionalDirectWrites %s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str());

    if (!IsQuorumReachable()) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Quorum unreachable. %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str());
        Reply(MakeError(E_FAIL, "Quorum unreachable " + ExtendedDebugState()));
        return;
    }

    if (GetRunningDirectWrites().Count() >= GetQuorumDeficit()) {
        // Don't need to run more direct writes.
        // The running direct writes is enough to reach a quorum.
        return;
    }

    // We will try to get the required number of successful responses by sending
    // direct writes to handoffs and hosts to which requests were sent
    // indirectly.

    // Additional direct writes for handoffs.
    SendDirectWriteRequestsToHandoffs(
        GetQuorumDeficit() - GetRunningDirectWrites().Count());

    // Additional direct writes for desired when needed
    SendDirectWriteRequestsToDesired(
        GetQuorumDeficit() - GetRunningDirectWrites().Count());
}

void TWriteRequestExecutor::SendDirectWriteRequestsToDesired(size_t count)
{
    Y_DEBUG_ABORT_UNLESS(!IsReplied);
    if (!count) {
        return;
    }

    const auto hosts = VChunkConfig.GetDesiredPBuffers()
                           .Exclude(RequestedDirectWrites)
                           .Exclude(CompletedWrites)
                           .Exclude(FailedWrites)
                           .Exclude(IndirectCoordinator);

    for (THostIndex host: hosts) {
        SendDirectWriteRequest(host);
        if (--count == 0) {
            break;
        }
    }
}

void TWriteRequestExecutor::SendDirectWriteRequestsToHandoffs(size_t count)
{
    Y_DEBUG_ABORT_UNLESS(!IsReplied);
    if (!count) {
        return;
    }

    const auto hosts = VChunkConfig.GetSecondaryPBuffers()
                           .Exclude(RequestedDirectWrites)
                           .Exclude(CompletedWrites)
                           .Exclude(FailedWrites)
                           .Exclude(IndirectCoordinator);

    for (THostIndex host: hosts) {
        LOG_TRACE(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s SendDirectWriteRequestsToHandoffs %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str());

        SendDirectWriteRequest(host);
        if (--count == 0) {
            break;
        }
    }
}

void TWriteRequestExecutor::SendDirectWriteRequest(THostIndex host)
{
    Y_DEBUG_ABORT_UNLESS(!IsReplied);

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Send DirectWriteRequest to %s %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(host).c_str(),
        ExtendedDebugState().c_str());

    auto span = DirectBlockGroup->CreateChildSpan(
        Bundle->GetSpan().GetTraceId(),
        "TWriteRequestExecutor");
    if (span) {
        span->Attribute("HostIndex", ToString(host));
    }

    RequestedDirectWrites.Set(host);

    auto future = DirectBlockGroup->WriteBlocksToPBuffer(
        VChunkConfig.GetVChunkIndex(),
        host,
        Bundle->GetPBufferKey(),
        Bundle->GetVChunkRange(),
        Bundle->GetSgList(),
        Bundle->GetChecksums(),
        span ? span->GetTraceId() : NWilson::TTraceId());

    future.Subscribe(
        [self = shared_from_this(), host, span = std::move(span)]           //
        (const NThreading::TFuture<TDBGWriteBlocksResponse>& f) mutable {   //
            self->OnDirectWriteResponse(host, f.GetValue(), std::move(span));
        });
}

void TWriteRequestExecutor::OnDirectWriteResponse(
    THostIndex host,
    const TDBGWriteBlocksResponse& response,
    std::shared_ptr<NWilson::TSpan> span)
{
    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnDirectWriteResponse %s %s",
        LogTitle.GetWithTime().c_str(),
        PrintHostAndNode(host).c_str(),
        FormatError(response.Error).Quote().c_str());

    AnsweredDirectWrites.Set(host);

    if (!HasError(response.Error)) {
        CompletedWrites.Set(host);
        MaybeReplyOrNotifyBelated(THostMask::MakeOne(host));
        return;
    }

    FailedWrites.Set(host);
    UncertainWrites.Set(host);
    auto ender = TEndSpanWithError(std::move(span), response.Error);
    MaybeReplyOrNotifyBelated(THostMask::MakeOne(host));
    MaybeSendReplacementDirectWrite(response.Error);
}

void TWriteRequestExecutor::MaybeSendReplacementDirectWrite(
    const NProto::TError& error)
{
    if (IsReplied) {
        return;
    }

    if (!IsQuorumReachable()) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s It is impossible to reach a quorum. %s %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str(),
            FormatError(error).Quote().c_str());
        Reply(error);
        return;
    }

    const auto candidates = VChunkConfig.GetDesiredPBuffers()
                                .Union(VChunkConfig.GetSecondaryPBuffers())
                                .Exclude(RequestedDirectWrites)
                                .Exclude(FailedWrites)
                                .Exclude(CompletedWrites)
                                .Exclude(IndirectCoordinator);

    if (candidates.Empty()) {
        LOG_WARN(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s All hand-offs attempts are over. %s %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str(),
            FormatError(error).Quote().c_str());
        return;
    }

    SendDirectWriteRequest(*candidates.First());
}

void TWriteRequestExecutor::MaybeReplyOrNotifyBelated(THostMask answeredNow)
{
    if (IsReplied) {
        NotifyBelated(answeredNow);
        return;
    }

    if (IsQuorumReached()) {
        Reply(MakeError(S_OK));
    }
}

void TWriteRequestExecutor::Reply(NProto::TError error)
{
    Y_ABORT_IF(IsReplied, "TWriteRequestExecutor::Reply called twice");
    IsReplied = true;

    const auto duration = TInstant::Now() - StartAt;
    if (duration > SlowRequestTime) {
        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s [?] Slow request %s %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str(),
            FormatDuration(duration).c_str());
    }

    if (HasError(error)) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s [!] Reply error %s %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str(),
            FormatError(error).Quote().c_str());

        Y_ABORT_UNLESS(!IsQuorumReached());
    } else {
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Reply OK. %s",
            LogTitle.GetWithTime().c_str(),
            ExtendedDebugState().c_str());

        Y_ABORT_UNLESS(IsQuorumReached());
    }

    Bundle->Reply(
        std::move(error),
        DescribeHosts(RequestedDirectWrites.Union(RequestedIndirectWrites)));
}

void TWriteRequestExecutor::NotifyBelated(THostMask answeredNow)
{
    const auto fullyAnsweredNow =
        answeredNow.LogicalAnd(GetFullyAnsweredHosts());
    if (fullyAnsweredNow.Empty()) {
        return;
    }

    const auto hosts = DescribeHosts(fullyAnsweredNow);

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s NotifyBelated %s confirmed:%s uncertain:%s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str(),
        hosts.Confirmed.Print().c_str(),
        hosts.Uncertain.Print().c_str());

    Bundle->NotifyBelated(hosts);
}

void TWriteRequestExecutor::NotifyAbandoned()
{
    const auto hosts = RequestedDirectWrites.Union(RequestedIndirectWrites)
                           .Exclude(GetFullyAnsweredHosts());
    if (hosts.Empty()) {
        return;
    }

    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s NotifyAbandoned %s %s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str(),
        hosts.Print().c_str());

    Bundle->NotifyAbandoned(hosts);
}

void TWriteRequestExecutor::ScheduleHedging(TDuration hedgingDelay)
{
    if (!hedgingDelay) {
        return;
    }

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Schedule OnHedgingTimeout %s %s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str(),
        FormatDuration(hedgingDelay).c_str());

    DirectBlockGroup->Schedule(
        hedgingDelay,
        [weakSelf = weak_from_this()]()
        {
            if (auto self = weakSelf.lock()) {
                self->OnHedgingTimeout();
            }
        });
}

void TWriteRequestExecutor::ScheduleRequestTimeout()
{
    if (!RequestTimeout) {
        return;
    }

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Schedule OnRequestTimeout() %s",
        LogTitle.GetWithTime().c_str(),
        FormatDuration(RequestTimeout).c_str());

    DirectBlockGroup->Schedule(
        RequestTimeout,
        [weakSelf = weak_from_this()]()
        {
            if (auto self = weakSelf.lock()) {
                self->OnRequestTimeout();
            }
        });
}

void TWriteRequestExecutor::OnHedgingTimeout()
{
    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnHedgingTimeout %s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str());

    if (IsReplied) {
        return;
    }

    switch (WriteMode) {
        case EWriteMode::IndirectWrite: {
            MaybeSendAdditionalDirectWrites();
            break;
        }
        case EWriteMode::DirectWrite: {
            SendDirectWriteRequestsToHandoffs(GetQuorumDeficit());
            break;
        }
    }
}

void TWriteRequestExecutor::OnRequestTimeout()
{
    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Request timeout. %s",
        LogTitle.GetWithTime().c_str(),
        ExtendedDebugState().c_str());

    if (!IsReplied) {
        Reply(MakeError(E_TIMEOUT, "Write request timeout"));
    }
    NotifyAbandoned();
}

bool TWriteRequestExecutor::IsQuorumReached() const
{
    return CompletedWrites.Count() >= QuorumDirectBlockGroupHostCount;
}

bool TWriteRequestExecutor::IsQuorumReachable() const
{
    auto maybeSuccess = VChunkConfig.GetDesiredPBuffers()
                            .Union(VChunkConfig.GetSecondaryPBuffers())
                            .Exclude(FailedWrites);

    return maybeSuccess.Count() >= QuorumDirectBlockGroupHostCount;
}

size_t TWriteRequestExecutor::GetQuorumDeficit() const
{
    const size_t completedCount = CompletedWrites.Count();
    if (completedCount >= QuorumDirectBlockGroupHostCount) {
        return 0;
    }
    return QuorumDirectBlockGroupHostCount - completedCount;
}

THostMask TWriteRequestExecutor::GetRunningDirectWrites() const
{
    return RequestedDirectWrites.Exclude(CompletedWrites).Exclude(FailedWrites);
}

THostMask TWriteRequestExecutor::GetFullyAnsweredHosts() const
{
    const auto unansweredDirect =
        RequestedDirectWrites.Exclude(AnsweredDirectWrites);
    const auto unansweredIndirect =
        RequestedIndirectWrites.Exclude(AnsweredIndirectWrites);

    return RequestedDirectWrites.Union(RequestedIndirectWrites)
        .Exclude(unansweredDirect)
        .Exclude(unansweredIndirect);
}

TWriteHostsState TWriteRequestExecutor::DescribeHosts(THostMask hosts) const
{
    const auto requested = RequestedDirectWrites.Union(RequestedIndirectWrites);
    const auto fullyAnswered = hosts.LogicalAnd(GetFullyAnsweredHosts());

    return {
        .Requested = hosts.LogicalAnd(requested),
        .WithCopy = hosts.LogicalAnd(CompletedWrites),
        .Confirmed = fullyAnswered.Exclude(UncertainWrites),
        .Uncertain = fullyAnswered.LogicalAnd(UncertainWrites)};
}

TString TWriteRequestExecutor::ExtendedDebugState() const
{
    TStringBuilder result;
    result << "d:" << RequestedDirectWrites.Print();
    result << " i:" << IndirectCoordinator.Print()
           << RequestedIndirectWrites.Print();
    result << " c:" << CompletedWrites.Print();
    result << " f:" << FailedWrites.Print();
    result << " u:" << UncertainWrites.Print();
    return result;
}

TString TWriteRequestExecutor::PrintHostAndNode(THostIndex host) const
{
    return PrintHostAndNodeId(host, DirectBlockGroup->GetNodeId(host));
}

////////////////////////////////////////////////////////////////////////////////

TWriteRequestExecutorPtr CreateWriteRequestExecutor(
    NActors::TActorSystem* const actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    std::shared_ptr<TWriteRequestBundle> bundle)
{
    return std::make_shared<TWriteRequestExecutor>(
        actorSystem,
        logTitle,
        vChunkConfig,
        std::move(directBlockGroup),
        std::move(bundle));
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
