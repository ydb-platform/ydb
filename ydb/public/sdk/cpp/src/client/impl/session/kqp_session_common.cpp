#include "kqp_session_common.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <util/string/cast.h>

namespace NYdb::inline Dev {

std::uint64_t GetNodeIdFromSession(const std::string& sessionId) {
    if (sessionId.empty()) {
        return 0;
    }

    try {
        NKikimr::NOperationId::TOperationId opId(sessionId);
        const auto& nodeIds = opId.GetValue("node_id");
        if (nodeIds.size() != 1) {
            return 0;
        }

        return FromStringWithDefault<std::uint64_t>(*nodeIds[0], 0);
    } catch (...) {
        return 0;
    }
    return 0;
}

TKqpSessionCommon::TKqpSessionCommon(
    const std::string& sessionId, const std::string& endpoint,
    bool isOwnedBySessionPool, std::shared_ptr<const TSessionNode> owner)
    : Lock_()
    , SessionId_(sessionId)
    , EndpointKey_(endpoint, owner && owner->Id ? owner->Id : GetNodeIdFromSession(sessionId))
    , OwnerNode_(std::move(owner))
    , IsOwnedBySessionPool_(isOwnedBySessionPool)
    , State_(S_STANDALONE)
    , TimeToTouch_(TInstant::Now())
    , TimeInPast_(TInstant::Now())
    , CloseHandler_(nullptr)
    , NeedUpdateActiveCounter_(false)
{}

TKqpSessionCommon::~TKqpSessionCommon() {
    Unlink();
}

const std::string& TKqpSessionCommon::GetId() const {
    return SessionId_;
}

const std::string& TKqpSessionCommon::GetEndpoint() const {
    return EndpointKey_.GetEndpoint();
}

const TEndpointKey& TKqpSessionCommon::GetEndpointKey() const {
    return EndpointKey_;
}

// Can be called from interceptor, need lock
bool TKqpSessionCommon::MarkBroken() {
    std::lock_guard guard(Lock_);
    const bool firstTerminal = CloseRequest_.load(std::memory_order_relaxed) == ECloseRequest::None && State_ != S_BROKEN;
    if (State_ == EState::S_ACTIVE) {
        SetNeedUpdateActiveCounter(true);
    }
    State_ = EState::S_BROKEN;
    return firstTerminal;
}

bool TKqpSessionCommon::MarkAsClosing() {
    return RequestClose(false);
}

bool TKqpSessionCommon::IsAttachClosed() const {
    return CloseRequest_.load(std::memory_order_relaxed) == ECloseRequest::AttachClosed;
}

bool TKqpSessionCommon::RequestClose(bool attachClosed) {
    std::lock_guard guard(Lock_);
    const auto previous = CloseRequest_.load(std::memory_order_relaxed);
    if (attachClosed) {
        CloseRequest_.store(ECloseRequest::AttachClosed, std::memory_order_relaxed);
    }
    if (previous != ECloseRequest::None || State_ == S_BROKEN) {
        return false;
    }
    if (!attachClosed) {
        CloseRequest_.store(ECloseRequest::Graceful, std::memory_order_relaxed);
    }
    // The pool owns idle sessions until it unlinks them.
    if (State_ == S_IDLE) {
        return true;
    }
    if (State_ == EState::S_ACTIVE) {
        SetNeedUpdateActiveCounter(true);
    }

    State_ = EState::S_CLOSING;
    return true;
}

bool TKqpSessionCommon::MarkActive() {
    std::lock_guard guard(Lock_);
    if (State_ == EState::S_BROKEN || State_ == EState::S_CLOSING) {
        return false;
    }
    State_ = EState::S_ACTIVE;
    SetNeedUpdateActiveCounter(false);
    return true;
}

bool TKqpSessionCommon::TrySetPoolState(EState state) {
    Y_ASSERT(state == S_IDLE || state == S_ACTIVE);
    std::lock_guard guard(Lock_);
    if ((State_ != S_ACTIVE && State_ != S_IDLE) || IsOwnerRemoved()
        || CloseRequest_.load(std::memory_order_relaxed) != ECloseRequest::None) {
        return false;
    }
    State_ = state;
    SetNeedUpdateActiveCounter(state == S_ACTIVE);
    return true;
}

bool TKqpSessionCommon::IsOwnedBySessionPool() const {
    return IsOwnedBySessionPool_;
}

TKqpSessionCommon::EState TKqpSessionCommon::GetState() const {
    // See comments in InjectSessionStatusInterception about lock
    std::lock_guard guard(Lock_);
    return State_;
}

void TKqpSessionCommon::SetNeedUpdateActiveCounter(bool flag) {
    NeedUpdateActiveCounter_.store(flag, std::memory_order_relaxed);
}

bool TKqpSessionCommon::NeedUpdateActiveCounter() const {
    return NeedUpdateActiveCounter_.load(std::memory_order_relaxed);
}

// We need lock here because this method can be called from different thread
// if client makes simultaneous calls on one session.
// It should be possible to rewrite this part.
void TKqpSessionCommon::ScheduleTimeToTouch(TDuration interval,
    bool updateTimeInPast)
{
    auto now = TInstant::Now();

    std::lock_guard guard(Lock_);
    if (updateTimeInPast) {
        TimeInPast_ = now;
    }
    TimeToTouch_.store(now + interval, std::memory_order_relaxed);
}

void TKqpSessionCommon::ScheduleTimeToTouchFast(TDuration interval,
    bool updateTimeInPast)
{
    auto now = TInstant::Now();
    if (updateTimeInPast) {
        TimeInPast_ = now;
    }
    TimeToTouch_.store(now + interval, std::memory_order_relaxed);
}

TInstant TKqpSessionCommon::GetTimeToTouchFast() const {
    return TimeToTouch_.load(std::memory_order_relaxed);
}

TInstant TKqpSessionCommon::GetTimeInPastFast() const {
    return TimeInPast_;
}

void TKqpSessionCommon::UpdateServerCloseHandler(IServerCloseHandler* handler) {
    CloseHandler_.store(handler, std::memory_order_release);
}

std::unique_ptr<TKqpSessionCommon> TKqpSessionCommon::TakeFromPoolOnClose() {
    auto* handler = CloseHandler_.load(std::memory_order_acquire);
    return handler ? handler->TakeClosedSession(this) : nullptr;
}

////////////////////////////////////////////////////////////////////////////////

std::function<void(TKqpSessionCommon*)> TKqpSessionCommon::GetSmartDeleter(std::shared_ptr<ISessionClient> client)
{
    return [client](TKqpSessionCommon* sessionImpl) {
        sessionImpl->PropagatedDeadline_ = std::nullopt;

        switch (sessionImpl->GetState()) {
            case TKqpSessionCommon::S_STANDALONE:
            case TKqpSessionCommon::S_BROKEN:
            case TKqpSessionCommon::S_CLOSING: {
                client->DeleteSession(sessionImpl);
                break;
            }
            case TKqpSessionCommon::S_IDLE:
            case TKqpSessionCommon::S_ACTIVE: {
                if (!client->ReturnSession(sessionImpl)) {
                    client->DeleteSession(sessionImpl);
                }
                break;
            }
        }
    };
}

} // namespace NYdb
