#include "flush_request.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/oracle.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/format.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

TFlushRequestExecutor::TFlushRequestExecutor(
    NActors::TActorSystem* actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    THostRoute route,
    TFlushHint hint,
    NWilson::TSpan span)
    : ActorSystem(actorSystem)
    , LogTitle(logTitle.GetChildWithTags(
          GetCycleCount(),
          {{"t", "Flush"},
           {"src",
            THostAndNodeId{
                .HostIndex = route.SourceHostIndex,
                .NodeId = directBlockGroup->GetNodeId(route.SourceHostIndex)}},
           {"dst",
            THostAndNodeId{
                .HostIndex = route.DestinationHostIndex,
                .NodeId =
                    directBlockGroup->GetNodeId(route.DestinationHostIndex)}}}))
    , VChunkConfig(vChunkConfig)
    , DirectBlockGroup(std::move(directBlockGroup))
    , Span(std::move(span))
    , Route(route)
    , Hint(std::move(hint))
    , Cooldown(DirectBlockGroup->GetOracle()->GetFlushRequestCooldown(
          THostMask::MakeFromRoute(Route)))
    , RequestTimeout(DirectBlockGroup->GetOracle()->GetFlushRequestTimeout())
{
    Y_ABORT_UNLESS(Route.SourceHostIndex != InvalidHostIndex);
    Y_ABORT_UNLESS(Route.DestinationHostIndex != InvalidHostIndex);
}

TFlushRequestExecutor::~TFlushRequestExecutor()
{
    if (!Promise.IsReady()) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Reply not sent",
            LogTitle.GetWithTime().c_str());

        Y_ABORT_UNLESS(false);
    }
}

void TFlushRequestExecutor::Run()
{
    if (!Cooldown) {
        DoRun();
    } else {
        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Flush cooldown time %s",
            LogTitle.GetWithTime().c_str(),
            FormatDuration(Cooldown).c_str());
        DirectBlockGroup->Schedule(
            Cooldown,
            [self = shared_from_this()]()
            {
                self->DoRun();   //
            });
    }
}

TString TFlushRequestExecutor::Print()
{
    TStringBuilder result;
    result << LogTitle.GetWithTime();
    result << Hint.DebugPrint(true);
    if (Cooldown) {
        result << ",Cooldown=" << FormatDuration(Cooldown);
    }
    result << (Promise.IsReady() ? ",Replied" : ",NotReplied");
    if (!TransportPromise.IsReady()) {
        result << ",TransportPending";
    }
    return result;
}

NThreading::TFuture<TFlushRequestExecutor::TResponse>
TFlushRequestExecutor::GetFuture() const
{
    return Promise.GetFuture();
}

NThreading::TFuture<TFlushRequestExecutor::TResponse>
TFlushRequestExecutor::GetTransportFuture() const
{
    return TransportPromise.GetFuture();
}

void TFlushRequestExecutor::DoRun()
{
    ScheduleRequestTimeout();

    auto future = DirectBlockGroup->SyncWithPBuffer(
        VChunkConfig.GetVChunkIndex(),
        Route.SourceHostIndex,
        Route.DestinationHostIndex,
        Hint.Segments,
        Span.GetTraceId());
    future.Subscribe(
        [self = shared_from_this()]   //
        (const NThreading::TFuture<TDBGFlushResponse>& f)
        {
            self->OnFlushResponse(f.GetValue());   //
        });
}

void TFlushRequestExecutor::OnFlushResponse(const TDBGFlushResponse& response)
{
    Y_ABORT_UNLESS(Hint.Segments.size() == response.Errors.size());

    TVector<TPBufferKey> flushOk;
    TVector<TPBufferKey> flushFailed;
    flushOk.reserve(Hint.Segments.size());
    for (size_t i = 0; i < Hint.Segments.size(); ++i) {
        if (HasError(response.Errors[i])) {
            LOG_ERROR(
                *ActorSystem,
                NKikimrServices::NBS_PARTITION,
                "%s Flush failed: %s %s %s",
                LogTitle.GetWithTime().c_str(),
                Hint.Segments[i].PBufferKey.Print().c_str(),
                Hint.Segments[i].Range.Print().c_str(),
                FormatError(response.Errors[i]).Quote().c_str());

            flushFailed.push_back(Hint.Segments[i].PBufferKey);
        } else {
            flushOk.push_back(Hint.Segments[i].PBufferKey);
        }
    }

    if (Promise.IsReady()) {
        LOG_INFO(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Transport request retired after timeout: ok %zu, failed %zu",
            LogTitle.GetWithTime().c_str(),
            flushOk.size(),
            flushFailed.size());
    }

    TResponse result{
        .Route = Route,
        .FlushOk = std::move(flushOk),
        .FlushFailed = std::move(flushFailed)};
    TransportPromise.SetValue(result);
    Promise.TrySetValue(std::move(result));
}

void TFlushRequestExecutor::Reply(
    TVector<TPBufferKey> flushOk,
    TVector<TPBufferKey> flushFailed)
{
    Promise.TrySetValue(TResponse{
        .Route = Route,
        .FlushOk = std::move(flushOk),
        .FlushFailed = std::move(flushFailed)});
}

void TFlushRequestExecutor::ScheduleRequestTimeout()
{
    if (!RequestTimeout) {
        return;
    }

    LOG_DEBUG(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s Schedule OnRequestTimeout %s",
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

void TFlushRequestExecutor::OnRequestTimeout()
{
    if (Promise.IsReady()) {
        return;
    }

    // The transport request stays in flight: GetTransportFuture() completes
    // when it retires.
    LOG_WARN(
        *ActorSystem,
        NKikimrServices::NBS_PARTITION,
        "%s OnRequestTimeout.",
        LogTitle.GetWithTime().c_str());

    Reply({}, MakePBufferKeys(Hint.Segments));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
