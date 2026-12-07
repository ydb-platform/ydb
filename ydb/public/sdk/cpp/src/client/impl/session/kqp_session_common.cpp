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
    bool isOwnedBySessionPool, std::shared_ptr<const NYdbGrpc::TChannelLifetime> attachChannel)
    : Lock_()
    , SessionId_(sessionId)
    , EndpointKey_(endpoint, GetNodeIdFromSession(sessionId), std::move(attachChannel))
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
    const bool firstTerminal = !CloseRequested_ && State_ != EState::S_BROKEN;
    if (State_ == EState::S_ACTIVE) {
        SetNeedUpdateActiveCounter(true);
    }
    State_ = EState::S_BROKEN;
    return firstTerminal;
}

bool TKqpSessionCommon::MarkAsClosing() {
    std::lock_guard guard(Lock_);
    if (CloseRequested_ || State_ == S_BROKEN) {
        return false;
    }
    CloseRequested_ = true;
    // Idle sessions may already be selected for checkout. Leave their state
    // intact, but remember shutdown even before the pool installs its handler.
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

bool TKqpSessionCommon::MarkIdle() {
    std::lock_guard guard(Lock_);
    if (CloseRequested_ || State_ == EState::S_BROKEN) {
        return false;
    }
    State_ = EState::S_IDLE;
    SetNeedUpdateActiveCounter(false);
    return true;
}

bool TKqpSessionCommon::CanReturnToPool() const {
    std::lock_guard guard(Lock_);
    return State_ == S_IDLE && !CloseRequested_;
}

bool TKqpSessionCommon::IsOwnedBySessionPool() const {
    return IsOwnedBySessionPool_.load(std::memory_order_relaxed);
}

bool TKqpSessionCommon::DropIfOwnerMissing(const TEndpointElectorSafe* endpoints) {
    const bool attachCancelled = EndpointKey_.Channel && EndpointKey_.Channel->Calls.stop_requested();
    if (!attachCancelled && (!endpoints || endpoints->IsSessionOwnerPresent(EndpointKey_, PoolOwnerNodeId_))) {
        return false;
    }
    MarkBroken();
    IsOwnedBySessionPool_.store(false, std::memory_order_relaxed);
    return true;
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
    CloseHandler_.store(handler);
}

void TKqpSessionCommon::CloseFromServer(std::weak_ptr<ISessionClient> client, std::string_view reason) noexcept {
    auto strong = client.lock();
    if (!strong) {
        // Session closed on the server after stopping client - do nothing
        // moreover pool maybe destoyed now
        return;
    }

    IServerCloseHandler* h = CloseHandler_.load();
    if (h) {
        h->OnCloseSession(this, strong, reason);
    }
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
