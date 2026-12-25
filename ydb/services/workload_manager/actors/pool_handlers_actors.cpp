#include "actors.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>

#include <ydb/services/workload_manager/common/events.h>
#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/session_updater.h>
#include <ydb/services/workload_manager/tables/table_queries.h>

#include <util/generic/mapfindptr.h>

#include <atomic>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_WORKLOAD_SERVICE

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NActors;

constexpr TDuration LEASE_DURATION = TDuration::Seconds(30);

// A session may outlive its pool handler. Keep IDs unique across handlers on this node.
ui64 NextPlacementId() {
    static std::atomic<ui64> sequence{ 0 };
    return sequence.fetch_add(1, std::memory_order_relaxed) + 1;
}

template <typename TDerived>
class TPoolHandlerActorBase: public TActor<TDerived> {
    using TBase = TActor<TDerived>;

    struct TCommonCounters {
        const NMonitoring::TDynamicCounterPtr CountersRoot;
        const NMonitoring::TDynamicCounterPtr CountersSubgroup;

        // Workload service counters
        NMonitoring::TDynamicCounters::TCounterPtr ActivePoolHandlers;

        // Pool counters
        NMonitoring::TDynamicCounters::TCounterPtr LocalInFly;
        NMonitoring::TDynamicCounters::TCounterPtr LocalDelayedRequests;
        NMonitoring::TDynamicCounters::TCounterPtr ContinueOk;
        NMonitoring::TDynamicCounters::TCounterPtr ContinueOverloaded;
        NMonitoring::TDynamicCounters::TCounterPtr ContinueError;
        NMonitoring::TDynamicCounters::TCounterPtr CleanupOk;
        NMonitoring::TDynamicCounters::TCounterPtr CleanupError;
        NMonitoring::TDynamicCounters::TCounterPtr Cancelled;
        NMonitoring::THistogramPtr DelayedTimeMs;
        NMonitoring::THistogramPtr RequestsLatencyMs;

        // Config counters
        NMonitoring::TDynamicCounters::TCounterPtr InFlightLimit;
        NMonitoring::TDynamicCounters::TCounterPtr QueueSizeLimit;
        NMonitoring::TDynamicCounters::TCounterPtr LoadCpuThreshold;

        TCommonCounters(NMonitoring::TDynamicCounterPtr counters, const TString& databaseId, const TString& poolId,
            const NResourcePool::TPoolSettings& poolConfig)
            : CountersRoot(counters)
            , CountersSubgroup(counters->GetSubgroup("pool", TStringBuilder() << databaseId << "/" << poolId))
        {
            Register();
            UpdateConfigCounters(poolConfig);
        }

        void CollectRequestLatency(TInstant continueTime) {
            if (continueTime) {
                RequestsLatencyMs->Collect((TInstant::Now() - continueTime).MilliSeconds());
            }
        }

        void UpdateConfigCounters(const NResourcePool::TPoolSettings& poolConfig) {
            InFlightLimit->Set(std::max(poolConfig.ConcurrentQueryLimit, 0));
            QueueSizeLimit->Set(std::max(poolConfig.QueueSize, 0));
            LoadCpuThreshold->Set(std::max(poolConfig.DatabaseLoadCpuThreshold, 0.0));
        }

        void OnCleanup(bool resetConfigCounters) {
            ActivePoolHandlers->Dec();

            if (resetConfigCounters) {
                InFlightLimit->Set(0);
                QueueSizeLimit->Set(0);
                LoadCpuThreshold->Set(0);
            }
        }

    private:
        void Register() {
            ActivePoolHandlers = CountersRoot->GetCounter("ActivePoolHandlers", false);
            ActivePoolHandlers->Inc();

            LocalInFly = CountersSubgroup->GetCounter("LocalInFly", false);
            LocalDelayedRequests = CountersSubgroup->GetCounter("LocalDelayedRequests", false);
            ContinueOk = CountersSubgroup->GetCounter("ContinueOk", true);
            ContinueOverloaded = CountersSubgroup->GetCounter("ContinueOverloaded", true);
            ContinueError = CountersSubgroup->GetCounter("ContinueError", true);
            CleanupOk = CountersSubgroup->GetCounter("CleanupOk", true);
            CleanupError = CountersSubgroup->GetCounter("CleanupError", true);
            Cancelled = CountersSubgroup->GetCounter("Cancelled", true);
            DelayedTimeMs = CountersSubgroup->GetHistogram("DelayedTimeMs", NMonitoring::ExponentialHistogram(20, 2, 4));
            RequestsLatencyMs = CountersSubgroup->GetHistogram("RequestsLatencyMs", NMonitoring::ExponentialHistogram(20, 2, 4));

            InFlightLimit = CountersSubgroup->GetCounter("InFlightLimit", false);
            QueueSizeLimit = CountersSubgroup->GetCounter("QueueSizeLimit", false);
            LoadCpuThreshold = CountersSubgroup->GetCounter("LoadCpuThreshold", false);
        }
    };

protected:
    struct TRequest {
        enum class EState {
            Pending,   // after TEvPlaceRequestIntoPool
            Finishing,   // after TEvCleanupRequest
            Canceling   // after TEvCancelRequest
        };

        TRequest(const TActorId& workerActorId, const TString& sessionId, ui64 queryId, ui64 placementId, const TString& requestText = "",
            std::shared_ptr<ISessionUpdater> wmSessionUpdater = nullptr)
            : WorkerActorId(workerActorId)
            , QueryId(queryId)
            , RequestKey{ sessionId, placementId }
            , RequestText(requestText)
            , WmSessionUpdater(wmSessionUpdater)
        {
        }

        const TActorId WorkerActorId;
        // Echoed back on TEvContinueRequest so the session actor can drop
        // stale/duplicate replies (see AcceptWmAdmissionReply).
        const ui64 QueryId;
        const TRequestKey RequestKey;
        const TString RequestText;
        const TInstant StartTime = TInstant::Now();
        TInstant ContinueTime;
        std::shared_ptr<ISessionUpdater> WmSessionUpdater;

        EState State = EState::Pending;
        bool Started = false;   // after TEvContinueRequest success
        bool CleanupRequired = false;
        bool UsedCpuQuota = false;
        TDuration Duration;
        TDuration CpuConsumed;
    };

public:
    TPoolHandlerActorBase(void (TDerived::*requestFunc)(TAutoPtr<IEventHandle>& ev), const TString& databaseId, const TString& poolId,
        const NResourcePool::TPoolSettings& poolConfig, NMonitoring::TDynamicCounterPtr counters)
        : TBase(requestFunc)
        , Counters(counters, databaseId, poolId, poolConfig)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , QueueSizeLimit(GetMaxQueueSize(poolConfig))
        , InFlightLimit(GetMaxInFlight(poolConfig))
        , PoolConfig(poolConfig)
    {
    }

    STRICT_STFUNC(StateFuncBase,
        // Workload service events
        sFunc(TEvents::TEvPoison, HandlePoison);
        hFunc(TEvPrivate::TEvStopPoolHandler, Handle);
        hFunc(TEvPrivate::TEvResolvePoolResponse, Handle);
        hFunc(TEvPrivate::TEvUpdatePoolSubscription, Handle);

        // Pool handler events
        hFunc(TEvPrivate::TEvCancelRequest, Handle);

        // Worker actor events
        hFunc(TEvCleanupRequest, Handle);
        IgnoreFunc(NKqp::TEvKqp::TEvCancelQueryResponse);

        // Schemeboard events
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle);
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted, Handle);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable);
    )

    virtual void PassAway() override {
        if (WatchPathId) {
            this->Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(0));
        }

        SendPoolInfoUpdate(std::nullopt, std::nullopt, Subscribers);
        this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new TEvPrivate::TEvStopPoolHandlerResponse(DatabaseId, PoolId));

        Counters.OnCleanup(ResetCountersOnStrop);

        TBase::PassAway();
    }

private:
    void HandlePoison() {
        YDB_LOG_WARN("[WorkloadService] Got poison, stop pool handler",
            {"logPrefix", LogPrefix()});
        this->PassAway();
    }

    void Handle(TEvPrivate::TEvStopPoolHandler::TPtr& ev) {
        YDB_LOG_INFO("[WorkloadService] Got stop pool handler request, waiting for requests",
            {"logPrefix", LogPrefix()},
            {"localSessionsSize", LocalSessions.size()});
        ResetCountersOnStrop = ev->Get()->ResetCounters;
        if (LocalSessions.empty()) {
            PassAway();
        } else {
            StopHandler = true;
        }
    }

    void Handle(TEvPrivate::TEvResolvePoolResponse::TPtr& ev) {
        auto event = std::move(ev->Get()->Event);
        const TString& sessionId = event->Get()->SessionId;
        const TString& requestText = event->Get()->RequestText;
        auto wmSessionUpdater = event->Get()->WmSessionUpdater;
        const TActorId& workerActorId = event->Sender;
        const ui64 queryId = event->Get()->QueryId;
        const bool duplicate = LocalSessions.contains(sessionId);
        const bool disabled = PoolConfig.IsDisabled();
        this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()),
            new TEvPrivate::TEvPlaceRequestIntoPoolResponse(DatabaseId, PoolId, sessionId, !disabled && !duplicate));

        // Subscribe even on rejection so a new handler observes the pool being re-enabled.
        UpdateSchemeboardSubscription(ev->Get()->PathId);
        // A resolve started before ALTER may still carry the previous limits.
        if (disabled) {
            if (wmSessionUpdater) {
                wmSessionUpdater->SetRequestState(ISessionUpdater::EState::NONE, TActivationContext::Now());
            }
            this->Send(workerActorId, new TEvContinueRequest(queryId, Ydb::StatusIds::PRECONDITION_FAILED, PoolId, PoolConfig,
                                          { NYql::TIssue(ResourcePoolDisabledMessage(PoolId, PoolConfig)) }));
            return;
        }

        if (duplicate) {
            this->Send(
                workerActorId, new TEvContinueRequest(queryId, Ydb::StatusIds::INTERNAL_ERROR, PoolId, PoolConfig,
                                   { NYql::TIssue(TStringBuilder() << "Got duplicate session id " << sessionId << " for pool " << PoolId) }));
            return;
        }

        YDB_LOG_DEBUG("[WorkloadService] Received new request",
            {"logPrefix", LogPrefix()},
            {"workerId", workerActorId},
            {"sessionId", sessionId},
            {"requestText", requestText});
        const auto it =
            LocalSessions.try_emplace(sessionId, workerActorId, sessionId, queryId, NextPlacementId(), requestText, wmSessionUpdater).first;
        TRequest* request = &it->second;
        Counters.LocalDelayedRequests->Inc();

        UpdatePoolConfig(ev->Get()->PoolConfig);

        if (auto cancelAfter = PoolConfig.QueryCancelAfter) {
            TActivationContext::Schedule(cancelAfter, new IEventHandle(this->SelfId(), this->SelfId(),
                                                          new TEvPrivate::TEvCancelRequest(sessionId), 0, request->RequestKey.PlacementId));
        }
        OnScheduleRequest(request);
    }

    void Handle(TEvCleanupRequest::TPtr& ev) {
        const TString& sessionId = ev->Get()->SessionId;
        const TActorId& workerActorId = ev->Sender;

        TRequest* request = MapFindPtr(LocalSessions, sessionId);
        if (!request || request->State == TRequest::EState::Canceling) {
            this->Send(workerActorId, new TEvCleanupResponse(Ydb::StatusIds::SUCCESS));
            return;
        }

        if (request->State == TRequest::EState::Finishing) {
            return;
        }
        request->State = TRequest::EState::Finishing;
        request->Duration = ev->Get()->Duration;
        request->CpuConsumed = ev->Get()->CpuConsumed;

        OnCleanupRequest(request);
    }

    void Handle(TEvPrivate::TEvCancelRequest::TPtr& ev) {
        TRequest* request = MapFindPtr(LocalSessions, ev->Get()->SessionId);
        if (!request || request->RequestKey.PlacementId != ev->Cookie || request->State == TRequest::EState::Finishing ||
            request->State == TRequest::EState::Canceling) {
            return;
        }

        request->State = TRequest::EState::Canceling;

        YDB_LOG_DEBUG("[WorkloadService] Cancel request by deadline",
            {"logPrefix", LogPrefix()},
            {"workerId", request->WorkerActorId},
            {"sessionId", request->RequestKey.SessionId});
        OnCleanupRequest(request);
    }

    void Handle(TEvPrivate::TEvUpdatePoolSubscription::TPtr& ev) {
        const auto& newSubscribers = ev->Get()->Subscribers;
        if (!UpdateSchemeboardSubscription(ev->Get()->PathId)) {
            SendPoolInfoUpdate(PoolConfig, SecurityObject, newSubscribers);
        }
        Subscribers.insert(newSubscribers.begin(), newSubscribers.end());
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
        if (ev->Get()->Key != WatchKey) {
            // Skip old paths watch notifications
            return;
        }

        const auto& result = ev->Get()->Result;
        if (!result) {
            YDB_LOG_WARN("[WorkloadService] Got empty notification",
                {"logPrefix", LogPrefix()});
            return;
        }

        if (result->GetStatus() != NKikimrScheme::StatusSuccess) {
            YDB_LOG_WARN("[WorkloadService] Got bad watch notification",
                {"logPrefix", LogPrefix()},
                {"status", result->GetStatus()},
                {"reason", result->GetReason()});
            return;
        }

        YDB_LOG_DEBUG("[WorkloadService] Got watch notification",
            {"logPrefix", LogPrefix()});

        NResourcePool::TPoolSettings poolConfig;
        ParsePoolSettings(result->GetPathDescription().GetResourcePoolDescription(), poolConfig);
        UpdatePoolConfig(poolConfig);

        const auto& pathDescription = result->GetPathDescription().GetSelf();
        SecurityObject = NACLib::TSecurityObject(pathDescription.GetOwner(), false);
        if (!SecurityObject->MutableACL()->ParseFromString(pathDescription.GetEffectiveACL())) {
            SecurityObject = std::nullopt;
        }
        SendPoolInfoUpdate(poolConfig, SecurityObject, Subscribers);
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev) {
        if (ev->Get()->Key != WatchKey) {
            // Skip old paths watch notifications
            return;
        }

        YDB_LOG_DEBUG("[WorkloadService] Got delete notification",
            {"logPrefix", LogPrefix()});
        SendPoolInfoUpdate(std::nullopt, std::nullopt, Subscribers);
    }

public:
    void ReplyContinue(TRequest* request, Ydb::StatusIds::StatusCode status, const TString& message) {
        ReplyContinue(request, status, { NYql::TIssue(message) });
    }

    void ReplyContinue(TRequest* request, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, const NYql::TIssues& issues = {}) {
        auto response = MakeHolder<TEvContinueRequest>(request->QueryId, status, PoolId, PoolConfig, issues);
        if (request->WmSessionUpdater) {
            request->WmSessionUpdater->SetRequestState(response->GetAdmissionResult() == TEvContinueRequest::EAdmissionResult::Reject
                                                           ? ISessionUpdater::EState::NONE
                                                           : ISessionUpdater::EState::EXITED, TActivationContext::Now());
        }
        this->Send(request->WorkerActorId, response.Release());

        if (status == Ydb::StatusIds::SUCCESS) {
            LocalInFlight++;
            request->Started = true;
            request->ContinueTime = TInstant::Now();
            Counters.LocalInFly->Inc();
            Counters.ContinueOk->Inc();
            Counters.DelayedTimeMs->Collect((TInstant::Now() - request->StartTime).MilliSeconds());
        } else {
            if (status == Ydb::StatusIds::OVERLOADED) {
                Counters.ContinueOverloaded->Inc();
            } else if (status == Ydb::StatusIds::CANCELLED) {
                Counters.Cancelled->Inc();
            } else {
                Counters.ContinueError->Inc();
                YDB_LOG_WARN("[WorkloadService] Reply continue error to session request",
                    {"logPrefix", LogPrefix()},
                    {"status", status},
                    {"workerActorId", request->WorkerActorId},
                    {"sessionId", request->RequestKey.SessionId},
                    {"requestText", request->RequestText},
                    {"issues", issues.ToOneLineString()});
            }
            RemoveRequest(request);
        }

        Counters.LocalDelayedRequests->Dec();
    }

    void FinalReply(TRequest* request, Ydb::StatusIds::StatusCode status, const TString& message) {
        FinalReply(request, status, { NYql::TIssue(message) });
    }

    void FinalReply(TRequest* request, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, NYql::TIssues issues = {}) {
        if (!request->Started && request->State != TRequest::EState::Finishing) {
            if (request->State == TRequest::EState::Canceling && status == Ydb::StatusIds::SUCCESS) {
                status = Ydb::StatusIds::CANCELLED;
                issues.AddIssue(TStringBuilder() << "Request was delayed during " << TInstant::Now() - request->StartTime
                                                 << ", that is larger than delay deadline " << PoolConfig.QueryCancelAfter << " in pool "
                                                 << PoolId << ", request was canceled");
            }
            ReplyContinue(request, status, issues);
            return;
        }

        if (request->Started) {
            LocalInFlight--;
            Counters.LocalInFly->Dec();
        } else {
            Counters.LocalDelayedRequests->Dec();
        }

        if (request->State == TRequest::EState::Canceling) {
            ReplyCancel(request);
        } else {
            ReplyCleanup(request, status, issues);
        }

        RemoveRequest(request);
    }

    void SendPoolInfoUpdate(const std::optional<NResourcePool::TPoolSettings>& config,
        const std::optional<NACLib::TSecurityObject>& securityObject, const std::unordered_set<TActorId>& subscribers) const {
        for (const auto& subscriber : subscribers) {
            this->Send(subscriber, new TEvUpdatePoolInfo(DatabaseId, PoolId, config, securityObject));
        }
    }

protected:
    bool RejectIfPoolDisabled(TRequest* request) {
        if (!PoolConfig.IsDisabled()) {
            return false;
        }
        ReplyContinue(request, Ydb::StatusIds::PRECONDITION_FAILED, ResourcePoolDisabledMessage(PoolId, PoolConfig));
        return true;
    }

    virtual bool ShouldResign() const = 0;
    virtual void OnScheduleRequest(TRequest* request) = 0;
    virtual void OnCleanupRequest(TRequest* request) = 0;

    virtual void RefreshState(bool refreshRequired = false) {
        Y_UNUSED(refreshRequired);
    };

protected:
    TRequest* GetRequest(const TRequestKey& requestKey) {
        auto* request = GetRequestSafe(requestKey);
        Y_ENSURE(request, "Invalid request key " << requestKey.ToString());
        return request;
    }

    TRequest* GetRequestSafe(const TRequestKey& requestKey) {
        auto* request = MapFindPtr(LocalSessions, requestKey.SessionId);
        return request && request->RequestKey.PlacementId == requestKey.PlacementId ? request : nullptr;
    }

    void RemoveRequest(TRequest* request) {
        auto event = std::make_unique<TEvPrivate::TEvFinishRequestInPool>(
            DatabaseId, PoolId, request->Duration, request->CpuConsumed, request->UsedCpuQuota);
        this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), event.release());

        LocalSessions.erase(request->RequestKey.SessionId);
        if (StopHandler && LocalSessions.empty()) {
            YDB_LOG_INFO("[WorkloadService] All requests finished, stop handler",
                {"logPrefix", LogPrefix()});
            PassAway();
        }
    }

    ui64 GetLocalInFlight() const {
        return LocalInFlight;
    }

    ui64 GetLocalSessionsCount() const {
        return LocalInFlight;
    }

    std::optional<TInstant> GetWaitDeadline(TInstant startTime) const {
        if (auto cancelAfter = PoolConfig.QueryCancelAfter) {
            return startTime + cancelAfter;
        }
        return std::nullopt;
    }

    TMaybe<double> GetLoadCpuThreshold() const {
        if (PoolConfig.DatabaseLoadCpuThreshold < 0.0) {
            return Nothing();
        }
        return PoolConfig.DatabaseLoadCpuThreshold;
    }

    TString LogPrefix() const {
        return TStringBuilder() << "[TPoolHandlerActorBase] ActorId: " << this->SelfId() << ", DatabaseId: " << DatabaseId
                                << ", PoolId: " << PoolId << ", ";
    }

private:
    void ReplyCleanup(const TRequest* request, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, const NYql::TIssues& issues = {}) {
        this->Send(request->WorkerActorId, new TEvCleanupResponse(status, issues));

        if (status == Ydb::StatusIds::SUCCESS) {
            Counters.CleanupOk->Inc();
            Counters.CollectRequestLatency(request->ContinueTime);
            YDB_LOG_DEBUG("[WorkloadService] Reply cleanup success to session local",
                {"logPrefix", LogPrefix()},
                {"workerActorId", request->WorkerActorId},
                {"sessionId", request->RequestKey.SessionId},
                {"localInFlight", LocalInFlight});
        } else {
            Counters.CleanupError->Inc();
            YDB_LOG_WARN("[WorkloadService] Reply cleanup error to session",
                {"logPrefix", LogPrefix()},
                {"status", status},
                {"workerActorId", request->WorkerActorId},
                {"sessionId", request->RequestKey.SessionId},
                {"issues", issues.ToOneLineString()});
        }
    }

    void ReplyCancel(const TRequest* request) {
        Counters.CollectRequestLatency(request->ContinueTime);

        // TODO: Represent SessionId as a struct with a workload kind so WLM can route cancellation to its owner.
        if (request->RequestKey.SessionId.StartsWith("bulk-upsert/")) {
            YDB_LOG_WARN("[WorkloadService] BulkUpsert exceeded QueryCancelAfter and will continue without a pool slot",
                {"logPrefix", LogPrefix()},
                {"workerActorId", request->WorkerActorId},
                {"sessionId", request->RequestKey.SessionId});
            return;
        }

        auto ev = std::make_unique<NKqp::TEvKqp::TEvCancelQueryRequest>();
        ev->Record.MutableRequest()->SetSessionId(request->RequestKey.SessionId);
        this->Send(NKqp::MakeKqpProxyID(this->SelfId().NodeId()), ev.release());

        Counters.Cancelled->Inc();
        YDB_LOG_INFO("[WorkloadService] Cancel request for worker session",
            {"logPrefix", LogPrefix()},
            {"workerActorId", request->WorkerActorId},
            {"sessionId", request->RequestKey.SessionId},
            {"localInFlight", LocalInFlight});
    }

    bool UpdateSchemeboardSubscription(TPathId pathId) {
        if (WatchPathId && *WatchPathId == pathId) {
            return false;
        }

        if (WatchPathId) {
            YDB_LOG_INFO("[WorkloadService] Pool path has changed",
                {"logPrefix", LogPrefix()},
                {"newPathId", pathId});
            this->Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(WatchKey));
            WatchKey++;
            WatchPathId = nullptr;
        }

        YDB_LOG_DEBUG("[WorkloadService] Subscribed on schemeboard notifications",
            {"logPrefix", LogPrefix()},
            {"path", pathId});
        WatchPathId = std::make_unique<TPathId>(pathId);
        this->Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(*WatchPathId, WatchKey));
        return true;
    }

    void UpdatePoolConfig(const NResourcePool::TPoolSettings& poolConfig) {
        if (PoolConfig == poolConfig) {
            return;
        }
        YDB_LOG_DEBUG("[WorkloadService] Pool config has changed",
            {"logPrefix", LogPrefix()},
            {"queueSize", poolConfig.QueueSize},
            {"inFlightLimit", poolConfig.ConcurrentQueryLimit});

        PoolConfig = poolConfig;
        QueueSizeLimit = GetMaxQueueSize(poolConfig);
        InFlightLimit = GetMaxInFlight(poolConfig);
        Counters.UpdateConfigCounters(poolConfig);
        RefreshState(true);

        if (ShouldResign()) {
            const TActorId& newHandler =
                this->RegisterWithSameMailbox(CreatePoolHandlerActor(DatabaseId, PoolId, poolConfig, Counters.CountersRoot));
            this->Send(
                NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new TEvPrivate::TEvResignPoolHandler(DatabaseId, PoolId, newHandler));
        }
    }

    static ui64 GetMaxQueueSize(const NResourcePool::TPoolSettings& poolConfig) {
        const auto queueSize = poolConfig.QueueSize;
        return queueSize == -1 ? std::numeric_limits<ui64>::max() : static_cast<ui64>(queueSize);
    }

    static ui64 GetMaxInFlight(const NResourcePool::TPoolSettings& poolConfig) {
        const auto concurrentQueryLimit = poolConfig.ConcurrentQueryLimit;
        return concurrentQueryLimit == -1 ? std::numeric_limits<ui64>::max() : static_cast<ui64>(concurrentQueryLimit);
    }

protected:
    TCommonCounters Counters;

    // Configuration
    const TString DatabaseId;
    const TString PoolId;
    ui64 QueueSizeLimit = std::numeric_limits<ui64>::max();
    ui64 InFlightLimit = std::numeric_limits<ui64>::max();

private:
    NResourcePool::TPoolSettings PoolConfig;
    std::optional<NACLib::TSecurityObject> SecurityObject;

    // Scheme board settings
    std::unique_ptr<TPathId> WatchPathId;
    ui64 WatchKey = 0;
    std::unordered_set<TActorId> Subscribers;

    // Pool state
    ui64 LocalInFlight = 0;
    std::unordered_map<TString, TRequest> LocalSessions;
    bool StopHandler = false;   // Stop than all requests finished
    bool ResetCountersOnStrop = true;
};

class TUnlimitedPoolHandlerActor: public TPoolHandlerActorBase<TUnlimitedPoolHandlerActor> {
    using TBase = TPoolHandlerActorBase<TUnlimitedPoolHandlerActor>;

public:
    TUnlimitedPoolHandlerActor(const TString& databaseId, const TString& poolId, const NResourcePool::TPoolSettings& poolConfig,
        NMonitoring::TDynamicCounterPtr counters)
        : TBase(&TBase::StateFuncBase, databaseId, poolId, poolConfig, counters)
    {
        Y_ENSURE(!ShouldResign());
    }

protected:
    bool ShouldResign() const override {
        return 0 < InFlightLimit && (InFlightLimit < std::numeric_limits<ui64>::max() || GetLoadCpuThreshold());
    }

    void OnScheduleRequest(TRequest* request) override {
        ReplyContinue(request);
    }

    void OnCleanupRequest(TRequest* request) override {
        FinalReply(request);
    }
};

class TFifoPoolHandlerActor: public TPoolHandlerActorBase<TFifoPoolHandlerActor> {
    using TBase = TPoolHandlerActorBase<TFifoPoolHandlerActor>;

    struct TCounters {
        // Fifo pool counters
        NMonitoring::TDynamicCounters::TCounterPtr PendingRequestsCount;
        NMonitoring::TDynamicCounters::TCounterPtr FinishingRequestsCount;
        NMonitoring::TDynamicCounters::TCounterPtr GlobalInFly;
        NMonitoring::TDynamicCounters::TCounterPtr GlobalDelayedRequests;
        NMonitoring::THistogramPtr PoolStateUpdatesBacklogMs;

        TCounters(NMonitoring::TDynamicCounterPtr countersSubgroup) {
            Register(countersSubgroup);
        }

        void UpdateGlobalState(const TPoolStateDescription& description) {
            GlobalInFly->Set(description.RunningRequests);
            GlobalDelayedRequests->Set(description.DelayedRequests);
        }

        void OnCleanup() {
            GlobalInFly->Set(0);
            GlobalDelayedRequests->Set(0);
        }

    private:
        void Register(NMonitoring::TDynamicCounterPtr countersSubgroup) {
            PendingRequestsCount = countersSubgroup->GetCounter("PendingRequestsCount", false);
            FinishingRequestsCount = countersSubgroup->GetCounter("FinishingRequestsCount", false);
            GlobalInFly = countersSubgroup->GetCounter("GlobalInFly", false);
            GlobalDelayedRequests = countersSubgroup->GetCounter("GlobalDelayedRequests", false);
            PoolStateUpdatesBacklogMs = countersSubgroup->GetHistogram(
                "PoolStateUpdatesBacklogMs", NMonitoring::LinearHistogram(20, 0, 3 * LEASE_DURATION.MillisecondsFloat() / 40));
        }
    };

    enum class EStartRequestCase {
        Pending,
        Delayed
    };

    static constexpr ui64 MAX_PENDING_REQUESTS = 1000;

public:
    TFifoPoolHandlerActor(const TString& databaseId, const TString& poolId, const NResourcePool::TPoolSettings& poolConfig,
        NMonitoring::TDynamicCounterPtr counters)
        : TBase(&TFifoPoolHandlerActor::StateFunc, databaseId, poolId, poolConfig, counters)
        , FifoCounters(Counters.CountersSubgroup)
    {
        Y_ENSURE(!ShouldResign());
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, HandleRefreshState);
            sFunc(TEvPrivate::TEvRefreshPoolState, HandleExternalRefreshState);
            hFunc(TEvPrivate::TEvCpuQuotaResponse, Handle);
            hFunc(TEvPrivate::TEvNodesInfoResponse, Handle);

            hFunc(TEvPrivate::TEvTablesCreationFinished, Handle);
            hFunc(TEvPrivate::TEvRefreshPoolStateResponse, Handle);
            hFunc(TEvPrivate::TEvDelayRequestResponse, Handle);
            hFunc(TEvPrivate::TEvStartRequestResponse, Handle);
            hFunc(TEvPrivate::TEvCleanupRequestsResponse, Handle);
            default:
                StateFuncBase(ev);
        }
    }

    void PassAway() override {
        FifoCounters.OnCleanup();

        TBase::PassAway();
    }

protected:
    bool ShouldResign() const override {
        return InFlightLimit == 0 || (InFlightLimit == std::numeric_limits<ui64>::max() && !GetLoadCpuThreshold());
    }

    void OnScheduleRequest(TRequest* request) override {
        if (PendingRequests.size() >= MAX_PENDING_REQUESTS) {
            ReplyContinue(request, Ydb::StatusIds::OVERLOADED,
                TStringBuilder() << "Request was rejected, number of local pending requests is " << PendingRequests.size()
                                 << ", that is larger than allowed limit " << MAX_PENDING_REQUESTS);
            return;
        }

        if (SaturationSub(GetLocalSessionsCount() - GetLocalInFlight(), InFlightLimit) > QueueSizeLimit) {
            ReplyContinue(request, Ydb::StatusIds::OVERLOADED,
                TStringBuilder() << "Request rejected for pool " << PoolId << ". Local pending/delayed requests: "
                                 << GetLocalSessionsCount() - GetLocalInFlight() << ". " << DescribeRequestLimit());
            return;
        }

        PendingRequests.emplace_back(request->RequestKey);
        FifoCounters.PendingRequestsCount->Inc();
        YDB_LOG_DEBUG("[WorkloadService] Request placed into pending queue",
            {"logPrefix", LogPrefix()},
            {"requestKey", request->RequestKey.ToString()},
            {"requestText", request->RequestText},
            {"pendingRequestsSize", PendingRequests.size()});

        // Notify proxy that request entered WM pending queue via shared interface
        if (request->WmSessionUpdater) {
            request->WmSessionUpdater->SetRequestState(ISessionUpdater::EState::PENDING, TActivationContext::Now());
        }

        if (!PreparingFinished) {
            this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new TEvPrivate::TEvPrepareTablesRequest(DatabaseId, PoolId));
        }

        RefreshState();
    }

    void OnCleanupRequest(TRequest* request) override {
        if (!request->CleanupRequired) {
            FinalReply(request);
        } else {
            AddFinishedRequest(request->RequestKey);
        }
        RefreshState();
    }

    void RefreshState(bool refreshRequired = false) override {
        if (!WaitingNodesInfo && TInstant::Now() - LastNodesInfoRefreshTime > LEASE_DURATION) {
            WaitingNodesInfo = true;
            this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new TEvPrivate::TEvNodesInfoRequest());
        }

        RefreshRequired |= refreshRequired;
        if (!PreparingFinished) {
            return;
        }

        DoCleanupRequests();
        if (RunningOperation) {
            return;
        }

        RemoveFinishedRequests();
        RefreshRequired |= !PendingRequests.empty();
        RefreshRequired |= (GetLocalInFlight() || !DelayedRequests.empty()) && TInstant::Now() - LastRefreshTime > LEASE_DURATION / 4;
        RefreshRequired |= GlobalState.AmountRequests() && TInstant::Now() - LastRefreshTime > LEASE_DURATION;
        if (RefreshRequired) {
            RefreshRequired = false;
            RunningOperation = true;
            this->Register(CreateRefreshPoolStateActor(this->SelfId(), DatabaseId, PoolId, LEASE_DURATION, Counters.CountersSubgroup));
        }
    }

private:
    TString DescribeRequestLimit() const {
        return TStringBuilder() << "Total limit: " << (InFlightLimit + QueueSizeLimit) << " (CONCURRENT_QUERY_LIMIT = " << InFlightLimit
                                << ", QUEUE_SIZE = " << QueueSizeLimit << ").";
    }

    void HandleRefreshState() {
        RefreshScheduled = false;
        YDB_LOG_TRACE("[WorkloadService] Try to start scheduled refresh",
            {"logPrefix", LogPrefix()});

        RefreshState();
        if (GetLocalSessionsCount() || GlobalState.AmountRequests()) {
            ScheduleRefresh();
        }
    }

    void HandleExternalRefreshState() {
        YDB_LOG_DEBUG("[WorkloadService] Got remote refresh request",
            {"logPrefix", LogPrefix()});
        RefreshState(true);
    }

    void Handle(TEvPrivate::TEvNodesInfoResponse::TPtr& ev) {
        WaitingNodesInfo = false;
        LastNodesInfoRefreshTime = TInstant::Now();
        NodeCount = ev->Get()->NodeCount;

        YDB_LOG_TRACE("[WorkloadService] Updated node info",
            {"logPrefix", LogPrefix()},
            {"nodeCount", NodeCount});
    }

    void Handle(TEvPrivate::TEvTablesCreationFinished::TPtr& ev) {
        if (ev->Get()->Success) {
            PreparingFinished = true;
            RefreshState();
            return;
        }

        NYql::TIssues issues = GroupIssues(ev->Get()->Issues, "Failed to create workload service tables");
        ForEachUnfinished(PendingRequests.begin(), PendingRequests.end(), [this, issues](TRequest* request) {
            ReplyContinue(request, Ydb::StatusIds::INTERNAL_ERROR, issues);
        });

        PendingRequests.clear();
        FifoCounters.PendingRequestsCount->Set(0);
    }

    void Handle(TEvPrivate::TEvRefreshPoolStateResponse::TPtr& ev) {
        RunningOperation = false;

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("[WorkloadService] refresh pool state failed",
                {"logPrefix", LogPrefix()},
                {"status", ev->Get()->Status},
                {"issues", ev->Get()->Issues.ToOneLineString()});
            RefreshRequired = true;
            ScheduleRefresh();
            return;
        }

        if (LastRefreshTime) {
            FifoCounters.PoolStateUpdatesBacklogMs->Collect((TInstant::Now() - LastRefreshTime).MilliSeconds());
        }
        LastRefreshTime = TInstant::Now();

        GlobalState = ev->Get()->PoolState;
        if (GlobalState.AmountRequests()) {
            ScheduleRefresh();
        }
        FifoCounters.UpdateGlobalState(GlobalState);
        YDB_LOG_TRACE("[WorkloadService] successfully refreshed pool state",
            {"logPrefix", LogPrefix()},
            {"flight", GlobalState.RunningRequests},
            {"delayed", GlobalState.DelayedRequests});

        RemoveFinishedRequests();

        size_t delayedRequestsCount = DelayedRequests.size();
        DoStartPendingRequest(GetLoadCpuThreshold());

        if (const ui64 delayedRequests = SaturationSub(GlobalState.AmountRequests() + PendingRequests.size(), InFlightLimit);
            delayedRequests > QueueSizeLimit) {
            RemoveBackRequests(PendingRequests, std::min(delayedRequests - QueueSizeLimit, PendingRequests.size()), [this](TRequest* request) {
                ReplyContinue(request, Ydb::StatusIds::OVERLOADED,
                    TStringBuilder() << "Request rejected for pool " << PoolId << ". Local pending requests: " << PendingRequests.size()
                                     << ". Global running/queued requests: " << GlobalState.AmountRequests() << ". " << DescribeRequestLimit());
            });
            FifoCounters.PendingRequestsCount->Set(PendingRequests.size());
        }

        if (PendingRequests.empty() && delayedRequestsCount > QueueSizeLimit) {
            RemoveBackRequests(DelayedRequests, delayedRequestsCount - QueueSizeLimit, [this, delayedRequestsCount](TRequest* request) {
                AddFinishedRequest(request->RequestKey);
                ReplyContinue(request, Ydb::StatusIds::OVERLOADED,
                    TStringBuilder() << "Request was rejected, number of local delayed requests is " << delayedRequestsCount
                                     << ", that is larger than allowed limit " << QueueSizeLimit << " for pool " << PoolId);
            });
        }

        DoDelayRequest();
        DoStartDelayedRequest(GetLoadCpuThreshold());
        RefreshState();
    };

    void Handle(TEvPrivate::TEvDelayRequestResponse::TPtr& ev) {
        if (!DelayCookie || ev->Cookie != DelayCookie) {
            return;
        }
        DelayCookie = 0;
        RunningOperation = false;
        ScheduleRefresh();

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("[WorkloadService] failed to delay request",
                {"logPrefix", LogPrefix()},
                {"status", ev->Get()->Status},
                {"requestKey", ev->Get()->RequestKey.ToString()},
                {"issues", ev->Get()->Issues.ToOneLineString()});
            NYql::TIssues issues = GroupIssues(ev->Get()->Issues, "Failed to put request in queue");
            ForUnfinished(ev->Get()->RequestKey, [this, ev, issues](TRequest* request) {
                ReplyContinue(request, ev->Get()->Status, issues);
            });
            RefreshRequired = true;
            return;
        }

        GlobalState.DelayedRequests++;
        FifoCounters.GlobalDelayedRequests->Inc();

        const TRequestKey& requestKey = ev->Get()->RequestKey;
        TRequest* request = GetRequestSafe(requestKey);
        if (request) {
            // Notify proxy that request moved to Delayed state via shared interface
            if (request->WmSessionUpdater) {
                request->WmSessionUpdater->SetRequestState(ISessionUpdater::EState::DELAYED, TActivationContext::Now());
            }
        } else {
            YDB_LOG_DEBUG("[WorkloadService] successfully delayed request",
                {"logPrefix", LogPrefix()},
                {"requestKey", requestKey.ToString()});
        }

        DoStartDelayedRequest(GetLoadCpuThreshold());
        RefreshState();
    };

    void Handle(TEvPrivate::TEvCpuQuotaResponse::TPtr& ev) {
        RunningOperation = false;

        if (!ev->Get()->QuotaAccepted) {
            YDB_LOG_DEBUG("[WorkloadService] Skipped request start due to load cpu threshold",
                {"logPrefix", LogPrefix()});
            if (static_cast<EStartRequestCase>(ev->Cookie) == EStartRequestCase::Pending) {
                NYql::TIssues issues = GroupIssues(
                    ev->Get()->Issues, TStringBuilder() << "Request was rejected, failed to request CPU quota for pool " << PoolId
                                                        << ", current CPU threshold is " << 100.0 * ev->Get()->MaxClusterLoad << "%");
                ForEachUnfinished(DelayedRequests.begin(), DelayedRequests.end(), [this, issues](TRequest* request) {
                    AddFinishedRequest(request->RequestKey);
                    ReplyContinue(request, Ydb::StatusIds::OVERLOADED, issues);
                });
            }
            RefreshState();
            return;
        }

        RemoveFinishedRequests();
        switch (static_cast<EStartRequestCase>(ev->Cookie)) {
            case EStartRequestCase::Pending:
                if (!RunningOperation && !DelayedRequests.empty()) {
                    RunningOperation = true;
                    StartRequest(GetRequest(DelayedRequests.front()));
                }
                break;

            case EStartRequestCase::Delayed:
                DoStartDelayedRequest(Nothing());
                break;
        }

        RefreshState();
    }

    void Handle(TEvPrivate::TEvStartRequestResponse::TPtr& ev) {
        if (!StartCookie || ev->Cookie != StartCookie) {
            return;
        }
        StartCookie = 0;
        RunningOperation = false;

        const TRequestKey& requestKey = ev->Get()->RequestKey;
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("[WorkloadService] failed start request",
                {"logPrefix", LogPrefix()},
                {"status", ev->Get()->Status},
                {"requestKey", requestKey.ToString()},
                {"issues", ev->Get()->Issues.ToOneLineString()});
            NYql::TIssues issues = GroupIssues(ev->Get()->Issues, "Failed to start request");
            ForUnfinished(requestKey, [this, ev, issues](TRequest* request) {
                AddFinishedRequest(request->RequestKey);
                ReplyContinue(request, ev->Get()->Status, issues);
            });
            RefreshState();
            return;
        }

        const ui32 nodeId = ev->Get()->NodeId;
        if (SelfId().NodeId() != nodeId) {
            YDB_LOG_DEBUG("[WorkloadService] first request in queue is remote, send notification to node",
                {"logPrefix", LogPrefix()},
                {"nodeId", nodeId});
            auto event = std::make_unique<TEvPrivate::TEvRefreshPoolState>();
            event->Record.SetPoolId(PoolId);
            event->Record.SetDatabase(DatabaseId);
            this->Send(NWorkloadManager::MakeServiceId(nodeId), std::move(event));
            RefreshState();
            return;
        }

        YDB_LOG_DEBUG("[WorkloadService] started request",
            {"logPrefix", LogPrefix()},
            {"requestKey", requestKey.ToString()});
        bool requestFound = false;
        while (!DelayedRequests.empty() && !requestFound) {
            ForUnfinished(DelayedRequests.front(), [this, requestKey, &requestFound](TRequest* request) {
                if (request->RequestKey == requestKey) {
                    requestFound = true;
                    // ALTER may have disabled the pool while the request waited or Start was in flight.
                    if (RejectIfPoolDisabled(request)) {
                        AddFinishedRequest(requestKey);
                        return;
                    }
                    request->UsedCpuQuota = !!GetLoadCpuThreshold();
                    GlobalState.RunningRequests++;
                    FifoCounters.GlobalInFly->Inc();
                    ReplyContinue(request);
                } else {
                    // Request was dropped due to lease expiration
                    PendingRequests.emplace_front(request->RequestKey);
                    FifoCounters.PendingRequestsCount->Inc();
                }
            });
            DelayedRequests.pop_front();
        }
        if (!requestFound) {
            AddFinishedRequest(requestKey);
        }

        ScheduleRefresh();
        RefreshState(!DelayedRequests.empty() && GlobalState.RunningRequests < InFlightLimit);
    };

    void Handle(TEvPrivate::TEvCleanupRequestsResponse::TPtr& ev) {
        RunningOperation = false;

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR("[WorkloadService] cleanup requests failed",
                {"logPrefix", LogPrefix()},
                {"status", ev->Get()->Status},
                {"issues", ev->Get()->Issues.ToOneLineString()});
        }

        for (const TRequestKey& requestKey : ev->Get()->RequestKeys) {
            YDB_LOG_TRACE("[WorkloadService] cleanuped request",
                {"logPrefix", LogPrefix()},
                {"requestKey", requestKey.ToString()});
            if (TRequest* request = GetRequestSafe(requestKey); request && request->State != TRequest::EState::Pending) {
                FinalReply(request, ev->Get()->Status, ev->Get()->Issues);
            }
        }

        RefreshState(true);
    };

private:
    void StartRequest(TRequest* request) {
        // For a distributed start the table selects the request. Use a separate cookie for this operation.
        StartCookie = request ? request->RequestKey.PlacementId : NextPlacementId();
        std::optional<TRequestKey> key;
        if (request) {
            key = request->RequestKey;
            request->CleanupRequired = true;
        }
        this->Register(CreateStartRequestActor(this->SelfId(), DatabaseId, PoolId, key, LEASE_DURATION, Counters.CountersSubgroup, StartCookie));
    }

    void DoStartPendingRequest(TMaybe<double> loadCpuThreshold) {
        RemoveFinishedRequests();
        if (RunningOperation) {
            return;
        }

        bool canStartRequest = QueueSizeLimit == 0 && GlobalState.RunningRequests < InFlightLimit;
        canStartRequest |= !GetLoadCpuThreshold() && DelayedRequests.size() + GlobalState.DelayedRequests == 0 && NodeCount &&
                           GlobalState.RunningRequests + NodeCount < InFlightLimit;
        if (!PendingRequests.empty() && canStartRequest) {
            RunningOperation = true;
            const TRequestKey& requestKey = PopPendingRequest();
            DelayedRequests.emplace_front(requestKey);
            if (loadCpuThreshold) {
                RequestCpuQuota(*loadCpuThreshold, EStartRequestCase::Pending);
            } else {
                StartRequest(GetRequest(requestKey));
            }
        }
    }

    void DoStartDelayedRequest(TMaybe<double> loadCpuThreshold) {
        RemoveFinishedRequests();
        if (RunningOperation) {
            return;
        }

        if ((!DelayedRequests.empty() || GlobalState.DelayedRequests) && GlobalState.RunningRequests < InFlightLimit) {
            RunningOperation = true;
            if (loadCpuThreshold) {
                RequestCpuQuota(*loadCpuThreshold, EStartRequestCase::Delayed);
            } else {
                StartRequest(nullptr);
            }
        }
    }

    void DoDelayRequest() {
        RemoveFinishedRequests();
        if (RunningOperation) {
            return;
        }

        if (!PendingRequests.empty()) {
            RunningOperation = true;
            const TRequestKey& requestKey = PopPendingRequest();
            TRequest* request = GetRequest(requestKey);
            DelayCookie = request->RequestKey.PlacementId;
            this->Register(CreateDelayRequestActor(this->SelfId(), DatabaseId, PoolId, requestKey, request->StartTime,
                GetWaitDeadline(request->StartTime), LEASE_DURATION, Counters.CountersSubgroup, DelayCookie));
            DelayedRequests.emplace_back(requestKey);
            request->CleanupRequired = true;
        }
    }

    void DoCleanupRequests() {
        if (RunningOperation) {
            return;
        }

        if (!FinishedRequests.empty()) {
            RunningOperation = true;
            this->Register(CreateCleanupRequestsActor(this->SelfId(), DatabaseId, PoolId, FinishedRequests, Counters.CountersSubgroup));
            FinishedRequests.clear();
            FifoCounters.FinishingRequestsCount->Set(0);
        }
    }

    void ScheduleRefresh() {
        if (RefreshScheduled) {
            return;
        }
        RefreshScheduled = true;
        this->Schedule(LEASE_DURATION / 2, new TEvents::TEvWakeup());
    }

    void RequestCpuQuota(double loadCpuThreshold, EStartRequestCase requestCase) const {
        this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new TEvPrivate::TEvCpuQuotaRequest(loadCpuThreshold / 100.0), 0,
            static_cast<ui64>(requestCase));
    }

private:
    void RemoveFinishedRequests() {
        if (RunningOperation) {
            return;
        }

        RemoveFinishedRequests(PendingRequests);
        RemoveFinishedRequests(DelayedRequests);
        FifoCounters.PendingRequestsCount->Set(PendingRequests.size());
    }

    void RemoveFinishedRequests(std::deque<TRequestKey>& requests) {
        while (!requests.empty()) {
            TRequest* request = GetRequestSafe(requests.front());
            if (!RequestFinished(request)) {
                break;
            }
            requests.pop_front();
        }
    }

    void RemoveBackRequests(std::deque<TRequestKey>& requests, size_t countToDelete, std::function<void(TRequest*)> func) {
        auto firstRequest = requests.begin() + (requests.size() - countToDelete);
        ForEachUnfinished(firstRequest, requests.end(), func);
        requests.erase(firstRequest, requests.end());
    }

    template <typename TIterator>
    void ForEachUnfinished(TIterator begin, TIterator end, std::function<void(TRequest*)> func) {
        for (; begin != end; ++begin) {
            ForUnfinished(*begin, func);
        }
    }

    void ForUnfinished(const TRequestKey& requestKey, std::function<void(TRequest*)> func) {
        TRequest* request = GetRequestSafe(requestKey);
        if (!RequestFinished(request)) {
            func(request);
        }
    }

    static bool RequestFinished(const TRequest* request) {
        return !request || request->State == TRequest::EState::Finishing || request->State == TRequest::EState::Canceling;
    }

private:
    TRequestKey PopPendingRequest() {
        TRequestKey requestKey = PendingRequests.front();
        PendingRequests.pop_front();
        FifoCounters.PendingRequestsCount->Dec();
        return requestKey;
    }

    void AddFinishedRequest(const TRequestKey& requestKey) {
        FinishedRequests.emplace_back(requestKey);
        FifoCounters.FinishingRequestsCount->Inc();
    }

private:
    TCounters FifoCounters;

    bool PreparingFinished = false;
    bool RefreshRequired = false;
    bool RunningOperation = false;
    ui64 DelayCookie = 0;
    ui64 StartCookie = 0;
    bool RefreshScheduled = false;

    std::deque<TRequestKey> PendingRequests;
    std::deque<TRequestKey> DelayedRequests;
    std::vector<TRequestKey> FinishedRequests;

    TInstant LastRefreshTime = TInstant::Zero();
    TPoolStateDescription GlobalState;

    bool WaitingNodesInfo = false;
    TInstant LastNodesInfoRefreshTime = TInstant::Zero();
    ui32 NodeCount = 0;
};

}   // anonymous namespace

IActor* CreatePoolHandlerActor(
    const TString& databaseId, const TString& poolId, const NResourcePool::TPoolSettings& poolConfig, NMonitoring::TDynamicCounterPtr counters) {
    if (poolConfig.ConcurrentQueryLimit == 0 || (poolConfig.ConcurrentQueryLimit == -1 && poolConfig.DatabaseLoadCpuThreshold < 0.0)) {
        return new TUnlimitedPoolHandlerActor(databaseId, poolId, poolConfig, counters);
    }
    return new TFifoPoolHandlerActor(databaseId, poolId, poolConfig, counters);
}

}   // namespace NKikimr::NWorkloadManager
