#include "session_pool.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>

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

std::unique_ptr<IGetSessionCtx> TSessionPool::TakeWaiter() {
    return Waiters_.empty() ? nullptr : std::move(Waiters_.extract(Waiters_.begin()).mapped());
}

void TSessionPool::TakeExpiredWaiters(TDeadline deadline, std::vector<std::unique_ptr<IGetSessionCtx>>& expired) {
    while (!Waiters_.empty() && Waiters_.begin()->first <= deadline) {
        expired.push_back(TakeWaiter());
    }
}

TSessionPool::TSessionPool(std::uint32_t maxActiveSessions, std::uint32_t minPoolSize)
    : Closed_(false)
    , ActiveSessions_(0)
    , MaxActiveSessions_(maxActiveSessions)
    , MinPoolSize_(minPoolSize)
{}

static void CloseAndDeleteSession(std::unique_ptr<TKqpSessionCommon>&& impl,
                                  std::shared_ptr<ISessionClient> client) {
    auto deleter = TKqpSessionCommon::GetSmartDeleter(client);
    TKqpSessionCommon* p = impl.release();
    p->MarkBroken();
    deleter(p);
}

void TSessionPool::ReplySessionToUser(
    TKqpSessionCommon* session,
    std::unique_ptr<IGetSessionCtx> ctx)
{
    if (!session) {
        ctx->ReplyNewSession();
        return;
    }
    Y_ABORT_UNLESS(session->GetState() == TKqpSessionCommon::S_IDLE);
    Y_ABORT_UNLESS(session->MarkActive());
    session->SetNeedUpdateActiveCounter(true);
    ctx->Reply(TStatus(TPlainStatus()), session);
}

std::unique_ptr<TKqpSessionCommon> TSessionPool::TakeIdleSession() {
    if (Sessions_.empty()) {
        return {};
    }
    auto session = std::move(Sessions_.extract(std::prev(Sessions_.end())).mapped());
    session->UpdateServerCloseHandler(nullptr);
    return session;
}

std::optional<TDeadline> TSessionPool::GetSession(std::unique_ptr<IGetSessionCtx> ctx) {
    std::unique_lock guard(Mtx_);
    if (MaxActiveSessions_ && ActiveSessions_ >= MaxActiveSessions_) {
        if (Waiters_.size() >= size_t{MaxActiveSessions_} * 10) {
            guard.unlock();
            FakeSessionsCounter_.Inc();
            ctx->Reply(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
            return {};
        }
        const auto deadline = ctx->GetDeadline();
        Waiters_.emplace(deadline, std::move(ctx));
        UpdateStats();
        guard.unlock();
        ExternalStatCollector_.IncPendingRequests();
        return deadline;
    }

    ++ActiveSessions_;
    auto session = TakeIdleSession();
    UpdateStats();
    guard.unlock();
    ReplySessionToUser(session.release(), std::move(ctx));
    return {};
}

void TSessionPool::OnSessionDeleted(TKqpSessionCommon& session) {
    const bool active = session.NeedUpdateActiveCounter();
    const bool owned = session.IsOwnedBySessionPool();
    if (active || (owned && IsOwnerPresent(session))) {
        ReleaseSessionSlot(active, owned);
    }
}

void TSessionPool::ReleaseSessionSlot(bool active, bool owned) {
    std::unique_ptr<TKqpSessionCommon> replacement;
    std::unique_ptr<IGetSessionCtx> getSessionCtx;
    {
        std::lock_guard guard(Mtx_);
        if (!Closed_ && owned) {
            getSessionCtx = TakeWaiter();
        }
        if (!getSessionCtx) {
            if (active) {
                Y_ABORT_UNLESS(ActiveSessions_);
                --ActiveSessions_;
                UpdateStats();
            }
            return;
        }
        if (active) {
            replacement = TakeIdleSession();
        }
        UpdateStats();
    }

    if (!active) {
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
        getSessionCtx->Reply(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
        return;
    }

    ReplySessionToUser(replacement.release(), std::move(getSessionCtx));
}

void TSessionPool::ClearOldWaiters() {
    std::vector<std::unique_ptr<IGetSessionCtx>> oldWaiters;
    {
        std::lock_guard guard(Mtx_);
        TakeExpiredWaiters(TDeadline::Now(), oldWaiters);
        if (!oldWaiters.empty()) {
            UpdateStats();
        }
    }

    for (auto& waiter : oldWaiters) {
        FakeSessionsCounter_.Inc();
        ExternalStatCollector_.IncConnectionTimeouts();
        waiter->Reply(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
}

void TSessionPool::ObserveSessionOwners(TEndpointElectorSafe& endpoints, std::shared_ptr<ISessionClient> client,
    TDisposeIdleSession dispose) {
    DisposeIdleSession_ = std::move(dispose);
    Endpoints_ = &endpoints;
    Client_ = client.get();
    // Discovery holds the owning client alive while calling its pool.
    endpoints.ObserveNodeRemoval(std::shared_ptr<INodeRemovalObserver>(std::move(client), this));
}

bool TSessionPool::IsOwnerPresent(const TKqpSessionCommon& session) const {
    return !Endpoints_ || Endpoints_->IsSessionOwnerPresent(session.GetEndpointKey(), session.GetPoolOwnerNodeId());
}

std::optional<TStatus> TSessionPool::CheckSessionOwner(const TEndpointKey& owner, std::uint64_t reportedNodeId) const {
    if (!Endpoints_ || Endpoints_->IsSessionOwnerPresent(owner, reportedNodeId)) {
        return {};
    }
    return TStatus(TPlainStatus(EStatus::BAD_SESSION, "Session owner is absent from discovery"));
}

void TSessionPool::OnNodesRemoved() {
    decltype(Sessions_) removed;
    {
        std::unique_lock guard(Mtx_);
        for (auto it = Sessions_.begin(); it != Sessions_.end();) {
            if (IsOwnerPresent(*it->second)) {
                ++it;
            } else {
                it->second->UpdateServerCloseHandler(nullptr);
                removed.insert(removed.end(), Sessions_.extract(it++));
            }
        }
        if (removed.empty()) {
            return;
        }
        InPoolSessionsCounter_.Apply(Sessions_.size());
        if (ExternalStatCollector_.HasExternalRegistry()) {
            // A metric callback may reenter the pool and change its counts.
            for (int pass = 0; pass < 2; ++pass) {
                const auto idle = Sessions_.size();
                const auto active = ActiveSessions_;
                guard.unlock();
                ExternalStatCollector_.UpdateConnectionCount(idle, active);
                guard.lock();
                if (idle == Sessions_.size() && active == ActiveSessions_) {
                    break;
                }
            }
        }
    }
    for (auto& [_, session] : removed) {
        NSessionCloseCommands::NodeRemoved.Execute(*session, Client_);
        DisposeIdleSession_(session.release());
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
        const bool present = IsOwnerPresent(*impl);
        bool active;
        if (!present || !impl->TryReturnToPool(active)) {
            impl->UpdateServerCloseHandler(nullptr);
            guard.unlock();
            if (!present) {
                NSessionCloseCommands::NodeRemoved.Execute(*impl, Client_);
            }
            return false;
        }

        if (auto maybeCtx = (active || ActiveSessions_ < MaxActiveSessions_) ? TakeWaiter() : nullptr) {
            impl->UpdateServerCloseHandler(nullptr);
            getSessionCtx = std::move(maybeCtx);
            if (!active)
                ++ActiveSessions_;
        } else {
            Sessions_.emplace(std::make_pair(
                impl->GetTimeToTouchFast(),
                impl));

            if (active) {
                Y_ABORT_UNLESS(ActiveSessions_);
                --ActiveSessions_;
            }
        }
        UpdateStats();
    }

    if (getSessionCtx) {
        ReplySessionToUser(impl, std::move(getSessionCtx));
    }

    return true;
}

void TSessionPool::Drain(std::function<bool(std::unique_ptr<TKqpSessionCommon>&&)> cb, bool close) {
    std::vector<std::unique_ptr<IGetSessionCtx>> waitersToReplyError;
    {
        std::lock_guard guard(Mtx_);
        Closed_ = close;
        for (auto it = Sessions_.begin(); it != Sessions_.end();) {
            it->second->UpdateServerCloseHandler(nullptr);
            const bool cont = cb(std::move(it->second));
            it = Sessions_.erase(it);
            if (!cont)
                break;
        }
        if (close) {
            // Collect all pending waiters to reply with error outside the lock.
            // When the pool is permanently closed, all pending session requests
            // must be rejected to avoid them waiting indefinitely.
            while (auto waiter = TakeWaiter()) {
                waitersToReplyError.push_back(std::move(waiter));
            }
        }
        UpdateStats();
    }
    for (auto& waiter : waitersToReplyError) {
        FakeSessionsCounter_.Inc();
        waiter->Reply(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
    }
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
                std::lock_guard guard(Mtx_);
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

                TakeExpiredWaiters(now, waitersToReplyError);

                UpdateStats();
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
                    CloseAndDeleteSession(std::move(sessionImpl), strongClient);
                }
            }

            for (auto& waiter : waitersToReplyError) {
                FakeSessionsCounter_.Inc();
                ExternalStatCollector_.IncConnectionTimeouts();
                waiter->Reply(CLIENT_RESOURCE_EXHAUSTED_ACTIVE_SESSION_LIMIT);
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

void TSessionPool::OnCloseSession(const TKqpSessionCommon* s, std::shared_ptr<ISessionClient> client,
    std::string_view reason) {
    std::unique_ptr<TKqpSessionCommon> session;
    {
        std::lock_guard guard(Mtx_);
        const auto timeToTouch = s->GetTimeToTouchFast();
        const auto id = s->GetId();
        auto it = Sessions_.find(timeToTouch);
        // Sessions_ is multimap of sessions sorted by scheduled time to run periodic task
        // Scan sessions with same scheduled time to find needed one. In most cases only one session here
        while (it != Sessions_.end() && it->first == timeToTouch) {
            if (id != it->second->GetId()) {
                it++;
                continue;
            }
            session = std::move(it->second);
            Sessions_.erase(it);
            break;
        }
    }

    if (session) {
        // Shutdown records CloseRequested_ without changing the pooled IDLE state.
        Y_ABORT_UNLESS(session->GetState() == TKqpSessionCommon::S_IDLE);
        if (session->MarkBroken()) {
            RecordSessionClosed(reason);
        }
        CloseAndDeleteSession(std::move(session), client);
    }
}

void TSessionPool::SetStatCollector(NSdkStats::TStatCollector::TSessionPoolStatCollector statCollector) {
    NSdkStats::TStatCollector::TSessionPoolStatCollector snapshot;
    std::int64_t idleCount = 0;
    std::int64_t usedCount = 0;
    {
        std::lock_guard guard(Mtx_);
        ActiveSessionsCounter_.Set(statCollector.ActiveSessions);
        InPoolSessionsCounter_.Set(statCollector.InPoolSessions);
        FakeSessionsCounter_.Set(statCollector.FakeSessions);
        SessionWaiterCounter_.Set(statCollector.Waiters);
        ExternalStatCollector_ = std::move(statCollector);
        snapshot = ExternalStatCollector_;
        idleCount = static_cast<std::int64_t>(Sessions_.size());
        usedCount = ActiveSessions_;
    }
    snapshot.UpdateConnectionCount(idleCount, usedCount);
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

void TSessionPool::UpdateStats() {
    ActiveSessionsCounter_.Apply(ActiveSessions_);
    InPoolSessionsCounter_.Apply(Sessions_.size());
    SessionWaiterCounter_.Apply(Waiters_.size());
    ExternalStatCollector_.UpdateConnectionCount(
        /*idle=*/static_cast<std::int64_t>(Sessions_.size()),
        /*used=*/ActiveSessions_
    );
}

}
}
