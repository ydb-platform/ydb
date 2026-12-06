#pragma once

#include "kqp_session_common.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/core_facility/core_facility.h>

#include <algorithm>
#include <exception>
#include <optional>

namespace NYdb::inline Dev {

class TOperation;
namespace NSessionPool {

class IGetSessionCtx : private TNonCopyable {
public:
    virtual ~IGetSessionCtx() = default;
    // Takes ownership of the session on successful checkout.
    virtual void Reply(TStatus status, TKqpSessionCommon* session = nullptr) = 0;
    virtual void ReplyNewSession() = 0;
    virtual TDeadline GetDeadline() const = 0;
};

//How often run session pool keep alive check
constexpr TDeadline::Duration PERIODIC_ACTION_INTERVAL = std::chrono::seconds(5);
constexpr TDeadline::Duration MAX_WAIT_SESSION_TIMEOUT = std::chrono::seconds(5); // Max time to wait session
constexpr std::uint64_t PERIODIC_ACTION_BATCH_SIZE = 10; // Max number of tasks to perform during one interval

template <typename TClient, typename TResult, typename TRpcSettings>
class TGetSessionCtx : public IGetSessionCtx {
public:
    template <typename TSettings>
    TGetSessionCtx(std::shared_ptr<TClient> client, const TSettings& settings)
        : Client(std::move(client))
        , RpcSettings(TRpcSettings::Make(settings))
    {}

    auto GetFuture() const { return Promise.GetFuture(); }

    TDeadline GetDeadline() const override {
        return std::min(RpcSettings.Deadline, TDeadline::AfterDuration(MAX_WAIT_SESSION_TIMEOUT));
    }

protected:
    NThreading::TPromise<TResult> Promise = NThreading::NewPromise<TResult>();
    std::shared_ptr<TClient> Client;
    TRpcSettings RpcSettings;
};

TStatus GetStatus(const TOperation& operation);
TStatus GetStatus(const TStatus& status);

TDuration RandomizeThreshold(TDuration duration);
bool IsSessionCloseRequested(const TStatus& status);

struct TSessionCloseCommand {
    std::string_view Reason;
    std::function<bool(TKqpSessionCommon&)> Transition;

    void Execute(TKqpSessionCommon& session, ISessionClient* client) const;
};

namespace NSessionCloseCommands {
inline const TSessionCloseCommand NodeRemoved{"node_removed", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand PoolIdleTimeout{"pool_idle_timeout", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand PoolGracefulShutdown{"pool_graceful_shutdown", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand ClientTimeout{"client_timeout", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand ClientCancelled{"client_cancelled", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand AttachClosed{"attach_closed", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand TransportError{"transport_error", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand NodeShutdown{"node_shutdown", &TKqpSessionCommon::MarkAsClosing};
inline const TSessionCloseCommand SessionShutdown{"session_shutdown", &TKqpSessionCommon::MarkAsClosing};
inline const TSessionCloseCommand BadSession{"bad_session", &TKqpSessionCommon::MarkBroken};
inline const TSessionCloseCommand SessionBusy{"session_busy", &TKqpSessionCommon::MarkBroken};

const TSessionCloseCommand* FromStatus(const TStatus& status);
}

template<typename TResponse>
NThreading::TFuture<TResponse> InjectSessionStatusInterception(
        std::shared_ptr<::NYdb::TKqpSessionCommon> impl, NThreading::TFuture<TResponse> asyncResponse,
        bool updateTimeout,
        TDuration timeout,
        std::function<void(const TResponse&, TKqpSessionCommon&)> cb = {})
{
    auto promise = NThreading::NewPromise<TResponse>();
    asyncResponse.Subscribe([impl, promise, cb, updateTimeout, timeout](NThreading::TFuture<TResponse> future) mutable {
        try {
            future.TryRethrow();
        } catch (...) {
            const auto client = impl->GetSessionClient();
            NSessionCloseCommands::TransportError.Execute(*impl, client.get());
            impl.reset();
            promise.SetException(std::current_exception());
            return;
        }
        Y_ABORT_UNLESS(future.HasValue());

        // TResponse can hold refcounted user provided data (TSession for example)
        // and we do not want to have copy of it (for example it can cause delay dtor call)
        // so using move semantic here is mandatory.
        // Also we must reset captured shared pointer to session impl
        TResponse value = std::move(future.ExtractValue());

        const TStatus& status = GetStatus(value);
        if (const auto* command = NSessionCloseCommands::FromStatus(status)) {
            const auto client = impl->GetSessionClient();
            command->Execute(*impl, client.get());
        } else {
            // NOTE: About GetState and lock
            // Simultanious call multiple requests on the same session make no sence, due to server limitation.
            // But user can perform this call, right now we do not protect session from this, it may cause
            // raise on session state if respoise is not success.
            // It should not be a problem - in case of this race we close session
            // or put it in to settler.
            if (updateTimeout && status.GetStatus() != EStatus::CLIENT_RESOURCE_EXHAUSTED) {
                impl->ScheduleTimeToTouch(RandomizeThreshold(timeout), impl->GetState() == TKqpSessionCommon::EState::S_ACTIVE);
            }
        }

        if (cb) {
            cb(value, *impl);
        }
        impl.reset();
        promise.SetValue(std::move(value));
    });
    return promise.GetFuture();
}

class TSessionPool : public IServerCloseHandler, private INodeRemovalObserver {
public:
    using TKeepAliveCmd = std::function<void(TKqpSessionCommon* s)>;
    using TDeletePredicate = std::function<bool(TKqpSessionCommon* s, size_t sessionsCount)>;
    TSessionPool(std::uint32_t maxActiveSessions, std::uint32_t minPoolSize = 0);

    // A queued request returns the deadline for clearing expired waiters.
    std::optional<TDeadline> GetSession(std::unique_ptr<IGetSessionCtx> ctx);

    template <typename TContext, typename TClient, typename TSettings, typename TConnections>
    auto GetSession(std::shared_ptr<TClient> client, const TSettings& settings, TConnections& connections) {
        auto ctx = std::make_unique<TContext>(client, settings);
        auto future = ctx->GetFuture();
        if (auto deadline = GetSession(std::move(ctx))) {
            auto pool = std::shared_ptr<TSessionPool>(std::move(client), this);
            connections.ScheduleDelayedTask([pool = std::move(pool)] { pool->ClearOldWaiters(); }, *deadline);
        }
        return future;
    }

    // Returns true if session returned to pool successfully
    bool ReturnSession(TKqpSessionCommon* impl);

    void OnSessionDeleted(TKqpSessionCommon& session);
    void OnSessionCreationFailed() { ReleaseSessionSlot(true, true); }
    std::optional<TStatus> CheckSessionOwner(const TEndpointKey& owner, std::uint64_t reportedNodeId) const;
    using TDisposeIdleSession = std::function<void(TKqpSessionCommon*)>;
    void ObserveSessionOwners(TEndpointElectorSafe& endpoints, std::shared_ptr<ISessionClient> client,
        TDisposeIdleSession dispose = std::default_delete<TKqpSessionCommon>());
    template <typename TSessionImpl, typename TResult, typename TMakeEmpty>
    void ValidateForCheckout(TResult& result, TMakeEmpty makeEmpty) {
        if (Endpoints_ && result.IsSuccess()) {
            auto& session = TSessionImpl::Get(result);
            if (auto failure = CheckSessionOwner(session.GetEndpointKey(), session.GetPoolOwnerNodeId())) {
                NSessionCloseCommands::NodeRemoved.Execute(session, Client_);
                result = TResult(std::move(*failure), makeEmpty());
            }
        }
    }

    void ClearOldWaiters();

    TPeriodicCb CreatePeriodicTask(std::weak_ptr<ISessionClient> weakClient, TKeepAliveCmd&& cmd, TDeletePredicate&& predicate);
    std::int64_t GetActiveSessions() const;
    std::int64_t GetActiveSessionsLimit() const;
    std::int64_t GetCurrentPoolSize() const;

    void Drain(std::function<bool(std::unique_ptr<TKqpSessionCommon>&&)> cb, bool close);
    void SetStatCollector(NSdkStats::TStatCollector::TSessionPoolStatCollector collector);

    void RecordConnectionCreateTime(double seconds);
    void RecordSessionClosed(std::string_view reason);

    void OnCloseSession(const TKqpSessionCommon*, std::shared_ptr<ISessionClient>,
        std::string_view) override;

private:
    bool IsOwnerPresent(const TKqpSessionCommon& session) const;
    void OnNodesRemoved() override;
    void ReleaseSessionSlot(bool active, bool owned);
    std::unique_ptr<TKqpSessionCommon> TakeIdleSession();
    std::unique_ptr<IGetSessionCtx> TakeWaiter();
    void TakeExpiredWaiters(TDeadline deadline, std::vector<std::unique_ptr<IGetSessionCtx>>& expired);
    void UpdateStats();
    static void ReplySessionToUser(TKqpSessionCommon* session, std::unique_ptr<IGetSessionCtx> ctx);

    mutable std::mutex Mtx_;
    bool Closed_;
    TEndpointElectorSafe* Endpoints_ = nullptr;
    ISessionClient* Client_ = nullptr;
    TDisposeIdleSession DisposeIdleSession_;

    std::multimap<TInstant, std::unique_ptr<TKqpSessionCommon>> Sessions_;
    std::multimap<TDeadline, std::unique_ptr<IGetSessionCtx>> Waiters_;

    std::int64_t ActiveSessions_;
    const std::uint32_t MaxActiveSessions_;
    const std::uint32_t MinPoolSize_;
    NSdkStats::TSessionCounter ActiveSessionsCounter_;
    NSdkStats::TSessionCounter InPoolSessionsCounter_;
    NSdkStats::TSessionCounter SessionWaiterCounter_;
    NSdkStats::TAtomicCounter<::NMonitoring::TRate> FakeSessionsCounter_;
    NSdkStats::TStatCollector::TSessionPoolStatCollector ExternalStatCollector_;
};

}
}
