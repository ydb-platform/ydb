#include "session_pool.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>

#include <util/generic/scope.h>
#include <util/random/random.h>

#include <algorithm>

namespace NYdb::inline Dev {
namespace NSessionPool {

using namespace NThreading;

constexpr std::uint64_t KEEP_ALIVE_RANDOM_FRACTION = 4;
static const TStatus CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT = TStatus(
    TPlainStatus(
        EStatus::CLIENT_RESOURCE_EXHAUSTED,
            "Active sessions limit exceeded"
        )
    );

TStatus GetStatus(const TOperation& operation) {
    return operation.Status();
}

TStatus GetStatus(const TStatus& status) {
    return status;
}

TDuration RandomizeThreshold(TDuration duration) {
    TDuration::TValue value = duration.GetValue();
    if (KEEP_ALIVE_RANDOM_FRACTION) {
        const std::int64_t randomLimit = value / KEEP_ALIVE_RANDOM_FRACTION;
        if (randomLimit < 2)
            return duration;
        value += static_cast<std::int64_t>(RandomNumber<std::uint64_t>(randomLimit));
    }
    return TDuration::FromValue(value);
}

namespace {

static const std::string ServerHintsKey{NYdb::YDB_SERVER_HINTS};

} // namespace

bool IsSessionCloseRequested(const TStatus& status) {
    const auto& meta = status.GetResponseMetadata();
    auto hints = meta.equal_range(ServerHintsKey);
    for (auto it = hints.first; it != hints.second; ++it) {
        if (it->second == NYdb::YDB_SESSION_CLOSE) {
            return true;
        }
    }

    return false;
}

void TSessionCloseCommand::Execute(TKqpSessionCommon& session, ISessionClient* client) const {
    // Count each session once; the first close reason wins.
    if (Transition(session) && client && session.IsOwnedBySessionPool()) {
        client->RecordSessionClosed(Reason);
    }
}

namespace NSessionCloseCommands {

namespace {

template<EStatus Code>
bool HasStatus(const TStatus& status) { return status.GetStatus() == Code; }

bool IsBreakingTransport(const TStatus& status) {
    const auto code = status.GetStatus();
    return status.IsTransportError()
        && code != EStatus::CLIENT_RESOURCE_EXHAUSTED
        && code != EStatus::CLIENT_OUT_OF_RANGE;
}

using TStatusCloseCommand =
    std::pair<std::function<bool(const TStatus&)>, const TSessionCloseCommand*>;

} // namespace

const TSessionCloseCommand* FromStatus(const TStatus& status) {
    static const TStatusCloseCommand Commands[] = {
        {&HasStatus<EStatus::CLIENT_DEADLINE_EXCEEDED>, &ClientTimeout},
        {&HasStatus<EStatus::CLIENT_CANCELLED>, &ClientCancelled},
        {&IsBreakingTransport, &TransportError},
        {&HasStatus<EStatus::SESSION_BUSY>, &SessionBusy},
        {&HasStatus<EStatus::BAD_SESSION>, &BadSession},
        {&IsSessionCloseRequested, &SessionShutdown},
    };
    const auto command = std::ranges::find_if(
        Commands,
        [&status](const auto& entry) { return entry.first(status); });
    return command == std::ranges::end(Commands) ? nullptr : command->second;
}

} // namespace NSessionCloseCommands

TSessionPool::TWaitersQueue::TWaitersQueue(std::uint32_t maxQueueSize)
    : MaxQueueSize_(maxQueueSize)
{
}

std::optional<TDeadline> TSessionPool::TWaitersQueue::TryPush(std::unique_ptr<IGetSessionCtx>& ctx) {
    if (Waiters_.size() >= MaxQueueSize_) {
        return {};
    }
    const auto deadline = ctx->GetDeadline();
    Waiters_.emplace(deadline, std::move(ctx));
    return deadline;
}

std::unique_ptr<IGetSessionCtx> TSessionPool::TWaitersQueue::TryGet() {
    if (Waiters_.empty()) {
        return {};
    }
    auto it = Waiters_.begin();
    auto result = std::move(it->second);
    Waiters_.erase(it);
    return result;
}

void TSessionPool::TWaitersQueue::GetOld(TDeadline deadline, std::vector<std::unique_ptr<IGetSessionCtx>>& oldWaiters) {
    auto it = Waiters_.begin();
    while (it != Waiters_.end()) {
        if (deadline < it->first) {
            break;
        }

        oldWaiters.emplace_back(std::move(it->second));

        Waiters_.erase(it++);
    }
}

std::uint32_t TSessionPool::TWaitersQueue::Size() const {
    return Waiters_.size(); 
}


TSessionPool::TSessionPool(std::uint32_t maxActiveSessions, std::uint32_t minPoolSize)
    : Closed_(false)
    , WaitersQueue_(maxActiveSessions * 10)
    , ActiveSessions_(0)
    , MaxActiveSessions_(maxActiveSessions)
    , MinPoolSize_(minPoolSize)
{}

std::unique_ptr<TKqpSessionCommon> TSessionPool::TakeIdleSession() {
    auto it = std::find_if(Sessions_.rbegin(), Sessions_.rend(), [](const auto& entry) {
        return entry.second->TrySetPoolState(TKqpSessionCommon::S_ACTIVE);
    });
    if (it == Sessions_.rend()) {
        return {};
    }
    it->second->UpdateServerCloseHandler(nullptr);
    auto session = std::move(it->second);
    Sessions_.erase(std::prev(it.base()));
    return session;
}

void TSessionPool::ReplySessionToUser(
    TKqpSessionCommon* session,
    std::unique_ptr<IGetSessionCtx> ctx)
{
    if (!session) {
        ctx->ReplyNewSession();
        return;
    }
    ctx->ReplySessionToUser(session);
}

std::optional<TDeadline> TSessionPool::GetSession(std::unique_ptr<IGetSessionCtx> ctx)
{
    std::unique_ptr<TKqpSessionCommon> sessionImpl;
    {
        std::unique_lock guard(Mtx_);
        if (MaxActiveSessions_ && ActiveSessions_ >= MaxActiveSessions_) {
            if (auto deadline = WaitersQueue_.TryPush(ctx)) {
                UpdateStats(std::move(guard));
                ExternalStatCollector_.IncPendingRequests();
                return deadline;
            }
            guard.unlock();
            FakeSessionsCounter_.Inc();
            ctx->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
            return {};
        }

        ++ActiveSessions_;
        sessionImpl = TakeIdleSession();
        UpdateStats(std::move(guard));
    }

    ReplySessionToUser(sessionImpl.release(), std::move(ctx));
    return {};
}

void TSessionPool::OnSessionDeleted(TKqpSessionCommon& session) {
    const bool active = session.NeedUpdateActiveCounter();
    // Evicting a retired idle session does not release an active slot.
    if (!active && (!session.IsOwnedBySessionPool() || session.IsOwnerRemoved())) {
        return;
    }
    std::unique_ptr<IGetSessionCtx> waiter;
    std::unique_ptr<TKqpSessionCommon> replacement;
    {
        std::unique_lock guard(Mtx_);
        if (!Closed_ && session.IsOwnedBySessionPool()) {
            waiter = WaitersQueue_.TryGet();
        }
        if (active && waiter) {
            replacement = TakeIdleSession();
        } else if (active) {
            Y_ABORT_UNLESS(ActiveSessions_);
            --ActiveSessions_;
        }
        UpdateStats(std::move(guard));
    }

    if (waiter) {
        session.SetNeedUpdateActiveCounter(false);
        if (active) {
            ReplySessionToUser(replacement.release(), std::move(waiter));
        } else {
            // Idle maintenance can release a waiter, but cannot create a session in its slot.
            waiter->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
        }
    }
}

void TSessionPool::RemoveSessionsOnMissingNodes(std::shared_ptr<ISessionClient> client) {
    std::vector<std::unique_ptr<TKqpSessionCommon>> removed;
    {
        std::unique_lock guard(Mtx_);
        for (auto it = Sessions_.begin(); it != Sessions_.end();) {
            if (it->second->IsOwnerRemoved()) {
                it->second->UpdateServerCloseHandler(nullptr);
                removed.push_back(std::move(it->second));
                it = Sessions_.erase(it);
            } else {
                ++it;
            }
        }
        if (!removed.empty() || UnpublishedIdleRemoval_) {
            UpdateStats(std::move(guard));
        }
    }
    for (auto& session : removed) {
        NSessionCloseCommands::NodeRemoved.Execute(*session, client.get());
        client->DeleteSession(session.release());
    }
}

void TSessionPool::ClearOldWaiters() {
    std::vector<std::unique_ptr<IGetSessionCtx>> oldWaiters;
    {
        std::unique_lock guard(Mtx_);
        WaitersQueue_.GetOld(TDeadline::Now(), oldWaiters);
        if (!oldWaiters.empty()) {
            UpdateStats(std::move(guard));
        }
    }

    for (auto& waiter : oldWaiters) {
        FakeSessionsCounter_.Inc();
        ExternalStatCollector_.IncConnectionTimeouts();
        waiter->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
}

bool TSessionPool::ReturnSession(TKqpSessionCommon* impl) {
    // Do not call ReplySessionToUser under the session pool lock
    std::unique_ptr<IGetSessionCtx> getSessionCtx;
    {
        std::unique_lock guard(Mtx_);
        if (Closed_)
            return false;

        // Register before checking eligibility so shutdown cannot miss the pool.
        impl->UpdateServerCloseHandler(this);
        const bool active = impl->NeedUpdateActiveCounter();
        const bool handoff = WaitersQueue_.Size() && (active || !MaxActiveSessions_ || ActiveSessions_ < MaxActiveSessions_);
        if (!impl->TrySetPoolState(handoff ? TKqpSessionCommon::S_ACTIVE : TKqpSessionCommon::S_IDLE)) {
            impl->UpdateServerCloseHandler(nullptr);
            return false;
        }

        if (handoff) {
            getSessionCtx = WaitersQueue_.TryGet();
            impl->UpdateServerCloseHandler(nullptr);
            if (!active) {
                ++ActiveSessions_;
            }
        } else {
            Sessions_.emplace(impl->GetTimeToTouchFast(), impl);
            if (active) {
                Y_ABORT_UNLESS(ActiveSessions_);
                --ActiveSessions_;
            }
        }
        UpdateStats(std::move(guard));
    }

    if (getSessionCtx) {
        ReplySessionToUser(impl, std::move(getSessionCtx));
    }

    return true;
}

TSessionPool::TIdleSessions TSessionPool::Drain() {
    TIdleSessions sessions;
    std::vector<std::unique_ptr<IGetSessionCtx>> waitersToReplyError;
    {
        std::unique_lock guard(Mtx_);
        Closed_ = true;
        sessions.swap(Sessions_);
        for (auto& entry : sessions) {
            entry.second->UpdateServerCloseHandler(nullptr);
        }
        while (auto waiter = WaitersQueue_.TryGet()) {
            waitersToReplyError.push_back(std::move(waiter));
        }
        UpdateStats(std::move(guard));
    }
    for (auto& waiter : waitersToReplyError) {
        FakeSessionsCounter_.Inc();
        waiter->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
    return sessions;
}

TPeriodicCb TSessionPool::CreatePeriodicTask(std::weak_ptr<ISessionClient> weakClient,
    TKeepAliveCmd&& cmd, TDeletePredicate&& deletePredicate)
{
    auto periodicCb = [this, weakClient, cmd=std::move(cmd), deletePredicate=std::move(deletePredicate)](NYdb::NIssue::TIssues&&, EStatus status) {
        if (status != EStatus::SUCCESS) {
            return false;
        }

        auto strongClient = weakClient.lock();
        if (!strongClient) {
            // No more clients alive - no need to run periodic,
            // moreover it is unsafe to touch this ptr!
            return false;
        } else {
            auto sessionCountToProcess = PERIODIC_ACTION_BATCH_SIZE;
            std::vector<std::unique_ptr<TKqpSessionCommon>> sessionsToTouch;
            sessionsToTouch.reserve(sessionCountToProcess);
            std::vector<std::unique_ptr<TKqpSessionCommon>> sessionsToDelete;
            sessionsToDelete.reserve(sessionCountToProcess);
            std::vector<std::unique_ptr<IGetSessionCtx>> waitersToReplyError;
            waitersToReplyError.reserve(sessionCountToProcess);
            const auto now = TDeadline::Now();
            const auto nowUtil = TInstant::Now();
            {
                std::unique_lock guard(Mtx_);
                {
                    auto& sessions = Sessions_;

                    auto it = sessions.begin();
                    while (it != sessions.end() && sessionCountToProcess--) {
                        if (nowUtil < it->second->GetTimeToTouchFast()) {
                            break;
                        }

                        if (deletePredicate(it->second.get(), sessions.size())) {
                            it->second->UpdateServerCloseHandler(nullptr);
                            sessionsToDelete.emplace_back(std::move(it->second));
                            sessions.erase(it++);
                        } else if (cmd) {
                            it->second->UpdateServerCloseHandler(nullptr);
                            sessionsToTouch.emplace_back(std::move(it->second));
                            sessions.erase(it++);
                        } else {
                            it++;
                        }
                    }
                }

                WaitersQueue_.GetOld(now, waitersToReplyError);

                UpdateStats(std::move(guard));
            }

            for (auto& sessionImpl : sessionsToTouch) {
                if (sessionImpl) {
                    Y_ABORT_UNLESS(sessionImpl->GetState() == TKqpSessionCommon::S_IDLE);
                    cmd(sessionImpl.release());
                }
            }

            for (auto& sessionImpl : sessionsToDelete) {
                if (sessionImpl) {
                    Y_ABORT_UNLESS(sessionImpl->GetState() == TKqpSessionCommon::S_IDLE);
                    NSessionCloseCommands::PoolIdleTimeout.Execute(*sessionImpl, strongClient.get());
                    strongClient->DeleteSession(sessionImpl.release());
                }
            }

            for (auto& waiter : waitersToReplyError) {
                FakeSessionsCounter_.Inc();
                ExternalStatCollector_.IncConnectionTimeouts();
                waiter->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
            }
        }

        return true;
    };
    return periodicCb;
}

std::int64_t TSessionPool::GetActiveSessions() const {
    std::lock_guard guard(Mtx_);
    return ActiveSessions_;
}

std::int64_t TSessionPool::GetActiveSessionsLimit() const {
    return MaxActiveSessions_;
}

std::int64_t TSessionPool::GetCurrentPoolSize() const {
    std::lock_guard guard(Mtx_);
    return Sessions_.size();
}

std::unique_ptr<TKqpSessionCommon> TSessionPool::TakeClosedSession(const TKqpSessionCommon* session) {
    std::lock_guard guard(Mtx_);
    auto [first, last] = Sessions_.equal_range(session->GetTimeToTouchFast());
    for (auto it = first; it != last; ++it) {
        if (it->second.get() == session) {
            auto idle = std::move(it->second);
            Sessions_.erase(it);
            // The attach reader still holds its mutex. Publish on deletion or discovery eviction.
            UnpublishedIdleRemoval_ = true;
            return idle;
        }
    }
    return {};
}

void TSessionPool::SetStatCollector(NSdkStats::TStatCollector::TSessionPoolStatCollector statCollector) {
    std::unique_lock guard(Mtx_);
    ActiveSessionsCounter_.Set(statCollector.ActiveSessions);
    InPoolSessionsCounter_.Set(statCollector.InPoolSessions);
    FakeSessionsCounter_.Set(statCollector.FakeSessions);
    SessionWaiterCounter_.Set(statCollector.Waiters);
    CollectPoolSizes_ = statCollector.ActiveSessions || statCollector.InPoolSessions ||
        statCollector.Waiters || statCollector.HasExternalRegistry();
    ExternalStatCollector_ = std::move(statCollector);
    UpdateStats(std::move(guard));
    ExternalStatCollector_.RecordPoolLimits(MinPoolSize_, MaxActiveSessions_);
}

void TSessionPool::RecordConnectionCreateTime(double seconds) {
    ExternalStatCollector_.RecordConnectionCreateTime(seconds);
}

void TSessionPool::RecordSessionClosed(std::string_view reason) {
    ExternalStatCollector_.IncSessionClosed(reason);
}

void TSessionPool::UpdateStats(std::unique_lock<std::mutex> guard) {
    UnpublishedIdleRemoval_ = false;
    if (!CollectPoolSizes_) {
        return;
    }
    ActiveSessionsCounter_.Apply(ActiveSessions_);
    InPoolSessionsCounter_.Apply(Sessions_.size());
    SessionWaiterCounter_.Apply(WaitersQueue_.Size());
    if (!ExternalStatCollector_.HasExternalRegistry() || PublishingStats_) {
        return;
    }
    PublishingStats_ = true;
    Y_DEFER { PublishingStats_ = false; };
    // Reentrant metric sinks can mutate the pool on every Set. Leave further changes to the next pool update.
    for (unsigned attempt = 0; attempt < 2; ++attempt) {
        const auto idle = Sessions_.size();
        const auto active = ActiveSessions_;
        {
            guard.unlock();
            Y_DEFER { guard.lock(); };
            ExternalStatCollector_.UpdateConnectionCount(idle, active);
        }
        if (idle == Sessions_.size() && active == ActiveSessions_) {
            return;
        }
    }
}

}
}
