#include "channel_detail.h"

#include "message.h"
#include "private.h"

#include <library/cpp/yt/memory/leaky_singleton.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/library/syncmap/map.h>

namespace NYT::NRpc {

////////////////////////////////////////////////////////////////////////////////

TChannelWrapper::TChannelWrapper(IChannelPtr underlyingChannel)
    : UnderlyingChannel_(std::move(underlyingChannel))
{
    YT_ASSERT(UnderlyingChannel_);
}

const std::string& TChannelWrapper::GetEndpointDescription() const
{
    return UnderlyingChannel_->GetEndpointDescription();
}

const NYTree::IAttributeDictionary& TChannelWrapper::GetEndpointAttributes() const
{
    return UnderlyingChannel_->GetEndpointAttributes();
}

IClientRequestControlPtr TChannelWrapper::Send(
    IClientRequestPtr request,
    IClientResponseHandlerPtr responseHandler,
    const TSendOptions& options)
{
    return UnderlyingChannel_->Send(
        std::move(request),
        std::move(responseHandler),
        options);
}

void TChannelWrapper::Terminate(const TError& error)
{
    UnderlyingChannel_->Terminate(error);
}

void TChannelWrapper::SubscribeTerminated(const TCallback<void(const TError&)>& callback)
{
    UnderlyingChannel_->SubscribeTerminated(callback);
}

void TChannelWrapper::UnsubscribeTerminated(const TCallback<void(const TError&)>& callback)
{
    UnderlyingChannel_->UnsubscribeTerminated(callback);
}

int TChannelWrapper::GetInflightRequestCount()
{
    return UnderlyingChannel_->GetInflightRequestCount();
}

const IMemoryUsageTrackerPtr& TChannelWrapper::GetChannelMemoryTracker()
{
    return UnderlyingChannel_->GetChannelMemoryTracker();
}

////////////////////////////////////////////////////////////////////////////////

void TClientRequestControlThunk::SetUnderlying(IClientRequestControlPtr underlying)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (!underlying) {
        return;
    }

    auto guard = Guard(SpinLock_);

    // NB: SetUnderlying can only be invoked once.
    // This protects from races on unguarded reads since once Underlying_ is non-null, it never changes.
    YT_VERIFY(!Underlying_);
    Underlying_ = std::move(underlying);

    auto canceled = UnderlyingCanceled_ = Canceled_;
    auto streamingPayloads = std::move(PendingStreamingPayloads_);
    auto streamingFeedback = PendingStreamingFeedback_;

    guard.Release();

    if (canceled) {
        Underlying_->Cancel();
    }

    for (auto& payload : streamingPayloads) {
        payload.Promise.SetFrom(Underlying_->SendStreamingPayload(payload.Payload));
    }

    if (streamingFeedback.Feedback.ReadPosition >= 0) {
        streamingFeedback.Promise.SetFrom(Underlying_->SendStreamingFeedback(streamingFeedback.Feedback));
    }
}

void TClientRequestControlThunk::Cancel()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(SpinLock_);

    if (Canceled_) {
        return;
    }

    Canceled_ = true;

    if (Underlying_ && !UnderlyingCanceled_) {
        UnderlyingCanceled_ = true;
        guard.Release();
        Underlying_->Cancel();
    }
}

TFuture<void> TClientRequestControlThunk::SendStreamingPayload(const TStreamingPayload& payload)
{
    auto guard = Guard(SpinLock_);

    if (Underlying_) {
        guard.Release();
        return Underlying_->SendStreamingPayload(payload);
    }

    auto promise = NewPromise<void>();
    PendingStreamingPayloads_.push_back({
        payload,
        promise,
    });
    return promise.ToFuture();
}

TFuture<void> TClientRequestControlThunk::SendStreamingFeedback(const TStreamingFeedback& feedback)
{
    auto guard = Guard(SpinLock_);

    if (Underlying_) {
        guard.Release();
        return Underlying_->SendStreamingFeedback(feedback);
    }

    if (!PendingStreamingFeedback_.Promise) {
        PendingStreamingFeedback_.Promise = NewPromise<void>();
    }
    auto promise = PendingStreamingFeedback_.Promise;

    PendingStreamingFeedback_.Feedback = TStreamingFeedback{
        std::max(PendingStreamingFeedback_.Feedback.ReadPosition, feedback.ReadPosition)
    };

    return promise;
}

////////////////////////////////////////////////////////////////////////////////

struct TClientRequestPerformanceProfiler::TMethodPerformanceCounters
{
    TMethodPerformanceCounters(const NProfiling::TProfiler& profiler)
        : AckTimeCounter(profiler.Timer("/request_time/ack"))
        , ReplyTimeCounter(profiler.Timer("/request_time/reply"))
        , ServerRemoteWaitTimeCounter(profiler
            .WithTag("recognized", "true")
            .Timer("/request_time/server_remote_wait"))
        , UnrecognizedServerRemoteWaitTimeCounter(profiler
            .WithTag("recognized", "false")
            .Timer("/request_time/server_remote_wait"))
        , TimeoutTimeCounter(profiler.Timer("/request_time/timeout"))
        , CancelTimeCounter(profiler.Timer("/request_time/cancel"))
        , TotalTimeCounter(profiler.Timer("/request_time/total"))
        , RequestCounter(profiler.Counter("/request_count"))
        , FailedRequestCounter(profiler.Counter("/failed_request_count"))
        , TimedOutRequestCounter(profiler.Counter("/timed_out_request_count"))
        , CancelledRequestCounter(profiler.Counter("/cancelled_request_count"))
        , RequestMessageBodySizeCounter(profiler.Counter("/request_message_body_bytes"))
        , RequestMessageAttachmentSizeCounter(profiler.Counter("/request_message_attachment_bytes"))
        , ResponseMessageBodySizeCounter(profiler
            .WithTag("recognized", "true")
            .Counter("/response_message_body_bytes"))
        , ResponseMessageAttachmentSizeCounter(profiler
            .WithTag("recognized", "true")
            .Counter("/response_message_attachment_bytes"))
        , UnrecognizedResponseMessageBodySizeCounter(profiler
            .WithTag("recognized", "false")
            .Counter("/response_message_body_bytes"))
        , UnrecognizedResponseMessageAttachmentSizeCounter(profiler
            .WithTag("recognized", "false")
            .Counter("/response_message_attachment_bytes"))
    { }

    NProfiling::TEventTimer AckTimeCounter;
    NProfiling::TEventTimer ReplyTimeCounter;
    NProfiling::TEventTimer ServerRemoteWaitTimeCounter;
    NProfiling::TEventTimer UnrecognizedServerRemoteWaitTimeCounter;
    NProfiling::TEventTimer TimeoutTimeCounter;
    NProfiling::TEventTimer CancelTimeCounter;
    NProfiling::TEventTimer TotalTimeCounter;

    NProfiling::TCounter RequestCounter;
    NProfiling::TCounter FailedRequestCounter;
    NProfiling::TCounter TimedOutRequestCounter;
    NProfiling::TCounter CancelledRequestCounter;
    NProfiling::TCounter RequestMessageBodySizeCounter;
    NProfiling::TCounter RequestMessageAttachmentSizeCounter;
    NProfiling::TCounter ResponseMessageBodySizeCounter;
    NProfiling::TCounter ResponseMessageAttachmentSizeCounter;
    NProfiling::TCounter UnrecognizedResponseMessageBodySizeCounter;
    NProfiling::TCounter UnrecognizedResponseMessageAttachmentSizeCounter;
};

const TClientRequestPerformanceProfiler::TMethodPerformanceCounters*
TClientRequestPerformanceProfiler::FindPerformanceCounters(
    std::string service,
    std::string method)
{
    using TCountersMap = NConcurrency::TSyncMap<std::pair<std::string, std::string>, TMethodPerformanceCounters>;

    return LeakySingleton<TCountersMap>()->Find(std::pair(service, method));
}

const TClientRequestPerformanceProfiler::TMethodPerformanceCounters*
TClientRequestPerformanceProfiler::GetPerformanceCounters(
    std::string service,
    std::string method)
{
    using TCountersMap = NConcurrency::TSyncMap<std::pair<std::string, std::string>, TMethodPerformanceCounters>;

    auto [counter, _] = LeakySingleton<TCountersMap>()->FindOrInsert(std::pair(service, method), [&] {
        auto profiler = RpcClientProfiler()
            .WithHot()
            .WithTag("yt_service", service)
            .WithTag("method", method, -1);
        return TMethodPerformanceCounters(profiler);
    });
    return counter;
}

TClientRequestPerformanceProfiler::TClientRequestPerformanceProfiler(std::string service, std::string method)
    : MethodCounters_(GetPerformanceCounters(std::move(service), std::move(method)))
{ }

void TClientRequestPerformanceProfiler::ProfileRequest(const TSharedRefArray& requestMessage)
{
    MethodCounters_->RequestCounter.Increment();
    MethodCounters_->RequestMessageBodySizeCounter.Increment(GetMessageBodySize(requestMessage));
    MethodCounters_->RequestMessageAttachmentSizeCounter.Increment(GetTotalMessageAttachmentSize(requestMessage));
}

void TClientRequestPerformanceProfiler::ProfileReply(const TSharedRefArray& responseMessage)
{
    MethodCounters_->ReplyTimeCounter.Record(Timer_.GetElapsedTime());
    ProfileReplyWithoutContext(responseMessage, MethodCounters_, /*recognized*/ true);
}

void TClientRequestPerformanceProfiler::ProfileReplyWithoutContext(
    const TSharedRefArray& responseMessage,
    const TMethodPerformanceCounters* counters,
    bool recognized)
{
    if (recognized) {
        counters->ResponseMessageBodySizeCounter.Increment(GetMessageBodySize(responseMessage));
        counters->ResponseMessageAttachmentSizeCounter.Increment(GetTotalMessageAttachmentSize(responseMessage));
    } else {
        counters->UnrecognizedResponseMessageBodySizeCounter.Increment(GetMessageBodySize(responseMessage));
        counters->UnrecognizedResponseMessageAttachmentSizeCounter.Increment(GetTotalMessageAttachmentSize(responseMessage));
    }

    NProto::TResponseHeader header;
    if (TryParseResponseHeader(responseMessage, &header) && header.has_server_remote_wait_time()) {
        const auto& timer = recognized
            ? counters->ServerRemoteWaitTimeCounter
            : counters->UnrecognizedServerRemoteWaitTimeCounter;
        timer.Record(NYT::FromProto<TDuration>(header.server_remote_wait_time()));
    }
}

void TClientRequestPerformanceProfiler::ProfileAcknowledgement()
{
    MethodCounters_->AckTimeCounter.Record(Timer_.GetElapsedTime());
}

void TClientRequestPerformanceProfiler::ProfileCancel()
{
    MethodCounters_->CancelTimeCounter.Record(Timer_.GetElapsedTime());
    MethodCounters_->CancelledRequestCounter.Increment();
}

void TClientRequestPerformanceProfiler::ProfileTimeout()
{
    MethodCounters_->TimeoutTimeCounter.Record(Timer_.GetElapsedTime());
    MethodCounters_->TimedOutRequestCounter.Increment();
}

void TClientRequestPerformanceProfiler::ProfileError(const TError& error)
{
    const auto errorCode = error.GetCode();
    if (errorCode == NYT::EErrorCode::Canceled) {
        ProfileCancel();
    } else if (errorCode == NYT::EErrorCode::Timeout) {
        ProfileTimeout();
    } else {
        MethodCounters_->FailedRequestCounter.Increment();
    }
}

TDuration TClientRequestPerformanceProfiler::ProfileComplete()
{
    auto elapsed = Timer_.GetElapsedTime();
    MethodCounters_->TotalTimeCounter.Record(elapsed);
    return elapsed;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NRpc
