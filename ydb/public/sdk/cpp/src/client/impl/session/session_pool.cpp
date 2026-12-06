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

std::optional<TDeadline> TSessionPool::TWaitersQueue::TryPush(std::unique_ptr<IGetSessionCtx>& p) {
    if (Waiters_.size() < MaxQueueSize_) {
        auto it = Waiters_.insert(std::make_pair(p->GetDeadline(), std::move(p)));
        return it->first;
    }
    return {};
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

std::optional<TDeadline> TSessionPool::GetSession(std::unique_ptr<IGetSessionCtx> ctx) {
    return GetSession(std::move(ctx), std::unique_lock(Mtx_), /*slotReserved=*/false);
}

std::optional<TDeadline> TSessionPool::GetSession(std::unique_ptr<IGetSessionCtx> ctx, std::unique_lock<std::mutex> guard, bool slotReserved)
{
    if (!slotReserved) {
        if (MaxActiveSessions_ && ActiveSessions_ >= MaxActiveSessions_) {
            auto deadline = WaitersQueue_.TryPush(ctx);
            UpdateStats(std::move(guard), deadline.has_value());
            if (deadline) {
                ExternalStatCollector_.IncPendingRequests();
            } else {
                FakeSessionsCounter_.Inc();
                ctx->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
            }
            return deadline;
        }
        IncrementActiveCounterUnsafe();
    }

    auto eligible = Sessions_.rbegin();
    while (eligible != Sessions_.rend() && !eligible->second->TrySetPoolState(TKqpSessionCommon::S_ACTIVE)) {
        ++eligible;
    }
    std::unique_ptr<TKqpSessionCommon> session;
    if (eligible != Sessions_.rend()) {
        session = std::move(Sessions_.extract(std::prev(eligible.base())).mapped());
        session->UpdateServerCloseHandler(nullptr);
    }
    UpdateStats(std::move(guard));
    if (session) {
        ctx->ReplySessionToUser(session.release());
    } else {
        ctx->ReplyNewSession();
    }
    return {};
}

void TSessionPool::OnSessionDeleted(TKqpSessionCommon& session) {
    const bool active = session.NeedUpdateActiveCounter();
    if (!active && (!session.IsOwnedBySessionPool() || session.IsOwnerRemoved())) {
        return;
    }
    std::unique_ptr<IGetSessionCtx> getSessionCtx;
    {
        std::unique_lock guard(Mtx_);
        if (!Closed_ && session.IsOwnedBySessionPool()) {
            getSessionCtx = WaitersQueue_.TryGet();
        }
        if (active && getSessionCtx) {
            session.SetNeedUpdateActiveCounter(false);
            GetSession(std::move(getSessionCtx), std::move(guard), /*slotReserved=*/true);
            return;
        }
        if (active) {
            DecrementActiveCounterUnsafe();
        }
        UpdateStats(std::move(guard));
    }

    if (getSessionCtx) {
        // Session was IDLE. It means session has been closed during
        // keep-alive activity inside session pool. In this case
        // we must not touch ActiveSession counter.
        // Moreover it is unsafe to recreate the session because session
        // may be closed during balancing or draining routine.
        // But we must feed waiters if we have some otherwise deadlock
        // is possible.
        // The above mentioned conditions is quite rare so
        // we can just return an error. In this case uplevel code should
        // start retry.
        getSessionCtx->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
}

void TSessionPool::ClearOldWaiters() {
    std::unique_lock guard(Mtx_);

    std::vector<std::unique_ptr<IGetSessionCtx>> oldWaiters;
    WaitersQueue_.GetOld(TDeadline::Now(), oldWaiters);
    UpdateStats(std::move(guard), !oldWaiters.empty());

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
        const bool handoff = WaitersQueue_.Size() && (active || ActiveSessions_ < MaxActiveSessions_);
        if (!impl->TrySetPoolState(handoff ? TKqpSessionCommon::S_ACTIVE : TKqpSessionCommon::S_IDLE)) {
            impl->UpdateServerCloseHandler(nullptr);
            return false;
        }

        if (handoff) {
            impl->UpdateServerCloseHandler(nullptr);
            getSessionCtx = WaitersQueue_.TryGet();
            if (!active)
                IncrementActiveCounterUnsafe();
        } else {
            Sessions_.emplace(std::make_pair(
                impl->GetTimeToTouchFast(),
                impl));

            if (active) {
                DecrementActiveCounterUnsafe();
            }
        }
        UpdateStats(std::move(guard));
    }

    if (getSessionCtx) {
        getSessionCtx->ReplySessionToUser(impl);
    }

    return true;
}

void TSessionPool::DecrementActiveCounterUnsafe() {
    Y_ABORT_UNLESS(ActiveSessions_);
    ActiveSessions_--;
}

void TSessionPool::IncrementActiveCounterUnsafe() {
    ActiveSessions_++;
}

void TSessionPool::RemoveSessionsOnMissingNodes(std::shared_ptr<ISessionClient> client) {
    for (auto& [_, session] : Drain(false)) {
        NSessionCloseCommands::NodeRemoved.Execute(*session, client.get());
        client->DeleteSession(session.release());
    }
}

TSessionPool::TIdleSessions TSessionPool::Drain(bool close) {
    TIdleSessions sessions;
    std::vector<std::unique_ptr<IGetSessionCtx>> waitersToReplyError;
    {
        std::unique_lock guard(Mtx_);
        if (close) {
            Closed_ = true;
            sessions.swap(Sessions_);
        } else {
            for (auto it = Sessions_.begin(); it != Sessions_.end();) {
                if (it->second->IsOwnerRemoved()) {
                    sessions.insert(sessions.end(), Sessions_.extract(it++));
                } else {
                    ++it;
                }
            }
        }
        for (auto& entry : sessions) {
            entry.second->UpdateServerCloseHandler(nullptr);
        }
        if (close) {
            // Collect all pending waiters to reply with error outside the lock.
            // When the pool is permanently closed, all pending session requests
            // must be rejected to avoid them waiting indefinitely.
            while (auto waiter = WaitersQueue_.TryGet()) {
                waitersToReplyError.push_back(std::move(waiter));
            }
        }
        UpdateStats(std::move(guard), close || !sessions.empty() || UnpublishedIdleRemoval_);
    }
    for (auto& waiter : waitersToReplyError) {
        FakeSessionsCounter_.Inc();
        waiter->ReplyError(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
    return sessions;
}

TPeriodicCb TSessionPool::CreatePeriodicTask(std::weak_ptr<ISessionClient> weakClient,
    TKeepAliveCmd&& cmd, TDuration closeIdleThreshold)
{
    auto periodicCb = [this, weakClient, cmd=std::move(cmd), closeIdleThreshold](NYdb::NIssue::TIssues&&, EStatus status) {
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

                        const auto idleTime = it->second->GetTimeToTouchFast() - it->second->GetTimeInPastFast();
                        if (idleTime >= closeIdleThreshold && sessions.size() > MinPoolSize_) {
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

            for (auto& session : sessionsToTouch) {
                Y_ABORT_UNLESS(session->GetState() == TKqpSessionCommon::S_IDLE);
                cmd(session.release());
            }

            for (auto& session : sessionsToDelete) {
                Y_ABORT_UNLESS(session->GetState() == TKqpSessionCommon::S_IDLE);
                NSessionCloseCommands::PoolIdleTimeout.Execute(*session, strongClient.get());
                strongClient->DeleteSession(session.release());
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

std::unique_ptr<TKqpSessionCommon> TSessionPool::TakeClosedSession(const TKqpSessionCommon* s) {
    std::unique_ptr<TKqpSessionCommon> session;
    {
        std::lock_guard guard(Mtx_);
        const auto timeToTouch = s->GetTimeToTouchFast();
        auto it = Sessions_.lower_bound(timeToTouch);
        // Sessions_ is multimap of sessions sorted by scheduled time to run periodic task
        // Scan sessions with same scheduled time to find needed one. In most cases only one session here
        while (it != Sessions_.end() && it->first == timeToTouch) {
            if (s != it->second.get()) {
                it++;
                continue;
            }
            session = std::move(it->second);
            Sessions_.erase(it);
            UnpublishedIdleRemoval_ = CollectPoolSizes_;
            break;
        }
    }

    return session;
}

void TSessionPool::SetStatCollector(NSdkStats::TStatCollector::TSessionPoolStatCollector statCollector) {
    NSdkStats::TStatCollector::TSessionPoolStatCollector snapshot;
    {
        std::unique_lock guard(Mtx_);
        ActiveSessionsCounter_.Set(statCollector.ActiveSessions);
        InPoolSessionsCounter_.Set(statCollector.InPoolSessions);
        FakeSessionsCounter_.Set(statCollector.FakeSessions);
        SessionWaiterCounter_.Set(statCollector.Waiters);
        CollectPoolSizes_ = statCollector.ActiveSessions || statCollector.InPoolSessions ||
            statCollector.Waiters || statCollector.HasExternalRegistry();
        ExternalStatCollector_ = std::move(statCollector);
        snapshot = ExternalStatCollector_;
        UpdateStats(std::move(guard));
    }
    snapshot.RecordPoolLimits(
        /*minPoolSize=*/static_cast<std::int64_t>(MinPoolSize_),
        /*maxPoolSize=*/static_cast<std::int64_t>(MaxActiveSessions_)
    );
}

void TSessionPool::RecordConnectionCreateTime(double seconds) {
    ExternalStatCollector_.RecordConnectionCreateTime(seconds);
}

void TSessionPool::RecordSessionClosed(std::string_view reason) {
    ExternalStatCollector_.IncSessionClosed(reason);
}

void TSessionPool::UpdateStats(std::unique_lock<std::mutex> guard, bool changed) {
    if (!CollectPoolSizes_ || !changed) {
        return;
    }
    UnpublishedIdleRemoval_ = false;
    ActiveSessionsCounter_.Apply(ActiveSessions_);
    InPoolSessionsCounter_.Apply(Sessions_.size());
    SessionWaiterCounter_.Apply(WaitersQueue_.Size());
    if (!ExternalStatCollector_.HasExternalRegistry() || PublishingStats_) {
        return;
    }
    PublishingStats_ = true;
    Y_DEFER { PublishingStats_ = false; };
    auto publish = [&](size_t idle, std::int64_t active) {
        guard.unlock();
        Y_DEFER { guard.lock(); };
        ExternalStatCollector_.UpdateConnectionCount(idle, active);
    };
    const auto idle = Sessions_.size();
    const auto active = ActiveSessions_;
    publish(idle, active);
    // A reentrant sink can change the counts on every publication.
    if (idle != Sessions_.size() || active != ActiveSessions_) {
        publish(Sessions_.size(), ActiveSessions_);
    }
}

}
}
