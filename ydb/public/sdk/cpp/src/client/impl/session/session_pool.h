#pragma once

#include "kqp_session_common.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/core_facility/core_facility.h>

#include <exception>

namespace NYdb::inline Dev {

class TOperation;
namespace NSessionPool {

class IGetSessionCtx : private TNonCopyable {
public:
    virtual ~IGetSessionCtx() = default;
    // Transfer ownership to ctx
    virtual void ReplySessionToUser(TKqpSessionCommon* session) = 0;
    virtual void ReplyError(TStatus status) = 0;
    virtual void ReplyNewSession() = 0;
    virtual void ScheduleOnDeadlineWaiterCleanup() = 0;
    virtual TDeadline GetDeadline() const = 0;
};

//How often run session pool keep alive check
constexpr TDeadline::Duration PERIODIC_ACTION_INTERVAL = std::chrono::seconds(5);
constexpr TDeadline::Duration MAX_WAIT_SESSION_TIMEOUT = std::chrono::seconds(5); // Max time to wait session
constexpr std::uint64_t PERIODIC_ACTION_BATCH_SIZE = 10; // Max number of tasks to perform during one interval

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

class TSessionPool : public IServerCloseHandler {
private:
    class TWaitersQueue {
    public:
        TWaitersQueue(std::uint32_t maxQueueSize);

        // returns true and gets ownership if queue size less than limit
        // otherwise returns false and doesn't not touch ctx
        IGetSessionCtx* TryPush(std::unique_ptr<IGetSessionCtx>& p);
        std::unique_ptr<IGetSessionCtx> TryGet();
        void GetOld(TDeadline deadline, std::vector<std::unique_ptr<IGetSessionCtx>>& oldWaiters);
        std::uint32_t Size() const;

    private:
        const std::uint32_t MaxQueueSize_;
        std::multimap<TDeadline, std::unique_ptr<IGetSessionCtx>> Waiters_;
    };
public:
    using TKeepAliveCmd = std::function<void(TKqpSessionCommon* s)>;
    using TDeletePredicate = std::function<bool(TKqpSessionCommon* s, size_t sessionsCount)>;
    TSessionPool(std::uint32_t maxActiveSessions, std::uint32_t minPoolSize = 0);

    // Extracts session from pool or creates new one ising given ctx
    void GetSession(std::unique_ptr<IGetSessionCtx> ctx);

    void BindSessionOwners(const TEndpointElectorSafe& endpoints) { Endpoints_ = &endpoints; }
    bool IsOwnerPresent(const TEndpointKey& key, std::uint64_t reported = 0) const {
        return !Endpoints_ || Endpoints_->IsSessionOwnerPresent(key, reported);
    }
    static const TStatus MissingOwnerStatus;
    template <typename TImpl, typename TResult>
    void ValidateCheckout(TResult& result) const {
        auto& handle = TImpl::Get(result);
        if (result.IsSuccess() && handle->DropIfOwnerMissing(Endpoints_)) {
            static_cast<TStatus&>(result) = MissingOwnerStatus;
            handle.reset();
        }
    }

    // Returns true if session returned to pool successfully
    bool ReturnSession(TKqpSessionCommon* impl, bool active);

    // Returns trun if has waiter and scheduled to create new session
    // too feed it
    bool CheckAndFeedWaiterNewSession(bool active);

    void ClearOldWaiters();

    TPeriodicCb CreatePeriodicTask(std::weak_ptr<ISessionClient> weakClient, TKeepAliveCmd&& cmd, TDeletePredicate&& predicate);
    std::int64_t GetActiveSessions() const;
    std::int64_t GetActiveSessionsLimit() const;
    std::int64_t GetCurrentPoolSize() const;
    void DecrementActiveCounter();
    void IncrementActiveCounterUnsafe();

    void Drain(std::function<bool(std::unique_ptr<TKqpSessionCommon>&&)> cb, bool close);
    void SetStatCollector(NSdkStats::TStatCollector::TSessionPoolStatCollector collector);

    void RecordConnectionCreateTime(double seconds);
    void RecordSessionClosed(std::string_view reason);

    void OnCloseSession(const TKqpSessionCommon*, std::shared_ptr<ISessionClient>,
        std::string_view) override;

private:
    using TSessions = TKqpSessionCommon::TIdleSessions;
    std::unique_ptr<TKqpSessionCommon> TakeSession(TSessions::iterator it);
    void UpdateStats();
    static void ReplySessionToUser(TKqpSessionCommon* session, std::unique_ptr<IGetSessionCtx> ctx);

    mutable std::mutex Mtx_;
    bool Closed_;
    const TEndpointElectorSafe* Endpoints_ = nullptr;
    std::uint64_t SweepRevision_ = 0;

    TIntrusiveList<TKqpSessionCommon::TIdleEntry> CheckedOwners_;
    TIntrusiveList<TKqpSessionCommon::TIdleEntry> PendingOwnerChecks_;
    TSessions Sessions_;
    TWaitersQueue WaitersQueue_;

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
