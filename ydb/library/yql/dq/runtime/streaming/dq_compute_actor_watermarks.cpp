#include "dq_compute_actor_watermarks.h"

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NYql::NDq {

using namespace NActors;

TDqComputeActorWatermarks::TDqComputeActorWatermarks(const TString& logPrefix, const ::NMonitoring::TDynamicCounterPtr& counters)
    : Impl(logPrefix, counters)
{
}

TDqComputeActorWatermarks::TDqComputeActorWatermarks(const TDqComputeActorWatermarks& parent, bool)
    : Impl(parent.Impl, true)
    , NotifyHandler(parent.NotifyHandler)
{
}

void TDqComputeActorWatermarks::RegisterInputChannel(ui64 inputId, TDuration idleTimeout, TInstant systemTime) {
    RegisterInput(inputId, true, idleTimeout, systemTime);
}

void TDqComputeActorWatermarks::RegisterAsyncInput(ui64 inputId, TDuration idleTimeout, TInstant systemTime) {
    RegisterInput(inputId, false, idleTimeout, systemTime);
}

void TDqComputeActorWatermarks::RegisterInput(ui64 inputId, bool isChannel, TDuration idleTimeout, TInstant systemTime)
{
    YDB_LOG_DEBUG("Watermarks. Register idle",
        {"logPrefix", GetLogPrefix()},
        {"#_num_0", (isChannel ? "channel" : "async input")},
        {"inputId", inputId},
        {"timeout", idleTimeout});
    auto registered = Impl.RegisterInput(TInputKey{ inputId, isChannel }, systemTime, idleTimeout);
    if (!registered) {
        YDB_LOG_ERROR("Watermarks. Repeated registration",
            {"logPrefix", GetLogPrefix()},
            {"inputId", inputId},
            {"#_num_0", (isChannel ? "channel" : "async input")});
    }
}

void TDqComputeActorWatermarks::UnregisterInputChannel(ui64 inputId, bool silent) {
    YDB_LOG_DEBUG("Watermarks. Unregister input channel",
        {"logPrefix", GetLogPrefix()},
        {"inputId", inputId});
    UnregisterInput(inputId, true, silent);
}

void TDqComputeActorWatermarks::UnregisterAsyncInput(ui64 inputId, bool silent) {
    YDB_LOG_DEBUG("Watermarks. Unregister async input",
        {"logPrefix", GetLogPrefix()},
        {"inputId", inputId});
    UnregisterInput(inputId, false, silent);
}

void TDqComputeActorWatermarks::UnregisterInput(ui64 inputId, bool isChannel, bool silent) {
    auto result = Impl.UnregisterInput(TInputKey{ inputId, isChannel });
    if (!result && !silent) {
        YDB_LOG_ERROR("Watermarks. Unregistered was not found",
            {"logPrefix", GetLogPrefix()},
            {"#_num_0", (isChannel ? "input channel" : "async input")},
            {"inputId", inputId});
    }
}

bool TDqComputeActorWatermarks::NotifyInChannelWatermarkReceived(ui64 inputId, TInstant watermark, TInstant systemTime) {
    return NotifyInputWatermarkReceived(inputId, true, watermark, systemTime);
}

bool TDqComputeActorWatermarks::NotifyAsyncInputWatermarkReceived(ui64 inputId, TInstant watermark, TInstant systemTime) {
    return NotifyInputWatermarkReceived(inputId, false, watermark, systemTime);
}

bool TDqComputeActorWatermarks::NotifyInputWatermarkReceived(ui64 inputId, bool isChannel, TInstant watermark, TInstant systemTime) {
    YDB_LOG_TRACE("Watermarks. notified about watermark",
        {"logPrefix", GetLogPrefix()},
        {"#_num_0", (isChannel ? "Channel " : "Async input ")},
        {"inputId", inputId},
        {"watermark", watermark});
    if (MaxWatermark < watermark) {
        MaxWatermark = watermark;
    }
    auto [nextWatermark, updated] = Impl.NotifyNewWatermark(TInputKey{ inputId, isChannel }, watermark, systemTime);
    if (nextWatermark) {
        PendingWatermark = nextWatermark;
    }
    if (updated && NotifyHandler) {
        NotifyHandler();
    }
    return updated;
}

bool TDqComputeActorWatermarks::NotifyWatermarkWasSent(TInstant watermark) {
    auto logPrefix = [watermark] {
        return TStringBuilder() << "Output notified about watermark '" << watermark << "'";
    };

    YDB_LOG_TRACE("Watermarks",
        {"logPrefix", GetLogPrefix()},
        {"logPrefix", logPrefix()});

    if (watermark < PendingWatermark) {
        YDB_LOG_DEBUG("Watermarks. before",
            {"logPrefix", GetLogPrefix()},
            {"logPrefix", logPrefix()},
            {"pendingWatermark", PendingWatermark});
        return false;
    }

    if (watermark > PendingWatermark) {
        YDB_LOG_ERROR("Watermarks. when was expected",
            {"logPrefix", GetLogPrefix()},
            {"logPrefix", logPrefix()},
            {"pendingWatermark", PendingWatermark});
        // We will try to ignore this error, but something strange happened
        return false;
    }

    return true;
}

TMaybe<TInstant> TDqComputeActorWatermarks::HandleIdleness(TInstant systemTime) {
    auto nextWatermark = Impl.HandleIdleness(systemTime);
    if (nextWatermark) {
        PendingWatermark = nextWatermark;
    }
    return nextWatermark;
}

bool TDqComputeActorWatermarks::HasPendingWatermark() const {
    return PendingWatermark.Defined();
}

TMaybe<TInstant> TDqComputeActorWatermarks::GetPendingWatermark() const {
    return PendingWatermark;
}

TMaybe<TInstant> TDqComputeActorWatermarks::GetMaxWatermark() const {
    return MaxWatermark;
}

TMaybe<TInstant> TDqComputeActorWatermarks::GetNextIdlenessCheckAt() const {
    return Impl.GetNextIdlenessCheckAt();
}

bool TDqComputeActorWatermarks::AddScheduledIdlenessCheck(TInstant checkTime) {
    return Impl.AddScheduledIdlenessCheck(checkTime);
}

bool TDqComputeActorWatermarks::ProcessIdlenessCheck(TInstant notifyTime) {
    return Impl.RemoveExpiredIdlenessChecks(notifyTime);
}

void TDqComputeActorWatermarks::PopPendingWatermark() {
    YDB_LOG_TRACE("Watermarks. Watermark was popped",
        {"logPrefix", GetLogPrefix()},
        {"#_*PendingWatermark", *PendingWatermark});
    PendingWatermark = Nothing();
}

[[nodiscard]] const TString& TDqComputeActorWatermarks::GetLogPrefix() const {
    return Impl.GetLogPrefix();
}

void TDqComputeActorWatermarks::SetLogPrefix(const TString& logPrefix) {
    Impl.SetLogPrefix(logPrefix);
}

void TDqComputeActorWatermarks::Out(IOutputStream& str) const {
    Impl.Out(str);
}

void TDqComputeActorWatermarks::TransferInput(TDqComputeActorWatermarks& otherTracker, ui64 inputId, bool isChannel) {
    Impl.TransferInput(otherTracker.Impl, TInputKey{ inputId, isChannel });
}

TDuration TDqComputeActorWatermarks::GetMaxIdleTimeout() const {
    return Impl.GetMaxIdleTimeout();
}

void TDqComputeActorWatermarks::SetNotifyHandler(TNotifyHandler notifyHandler) {
    NotifyHandler = std::move(notifyHandler);
}
}   // namespace NYql::NDq

template <>
void Out<NYql::NDq::NDqComputeActorWatermarksImpl::TInputKey>(IOutputStream& str, const NYql::NDq::NDqComputeActorWatermarksImpl::TInputKey& x) {
    str << "[" << (x.IsChannel ? "Channel " : "Input ") << x.InputId << "]";
}

template <>
void Out<NYql::NDq::TDqComputeActorWatermarks>(IOutputStream& str, const NYql::NDq::TDqComputeActorWatermarks& x) {
    x.Out(str);
}
