#pragma once

#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>

#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/common/cpu_quota_manager.h>
#include <ydb/services/workload_manager/common/events.h>
#include <ydb/services/workload_manager/common/helpers.h>

#include <queue>

namespace NKikimr::NWorkloadManager {

constexpr TDuration IDLE_DURATION = TDuration::Seconds(60);
constexpr TDuration POOL_SUBSCRIPTION_RETRY_DELAY = TDuration::Seconds(1);

struct TDatabaseState {
    struct TPoolSubscription {
        std::unordered_set<TActorId> Subscribers;
        TActorId Fetcher;
    };

    TActorId SelfId;
    bool& EnabledResourcePoolsOnServerless;
    NKikimrConfig::TWorkloadManagerConfig& WorkloadManagerConfig;

    std::vector<TEvPlaceRequestIntoPool::TPtr> PendingRequests = {};
    std::unordered_set<TString> PendingSessionIds = {};
    std::unordered_map<TString, std::vector<TEvCleanupRequest::TPtr>> PendingCancelRequests = {};   // Session ID to requests
    std::unordered_map<TString, TPoolSubscription> PendingSubscriptions = {};   // Pool ID to subscription
    bool HasDefaultPool = false;
    bool Serverless = false;
    bool DatabaseUnsupported = false;
    ui32 WatchKey = 0;

    TInstant LastUpdateTime = TInstant::Zero();

    void DoSubscribeRequest(TEvSubscribeOnPoolChanges::TPtr ev) {
        const TString& poolId = ev->Get()->PoolId;
        auto& subscription = PendingSubscriptions[poolId];
        if (subscription.Subscribers.empty()) {
            subscription.Fetcher =
                TActivationContext::Register(CreatePoolFetcherActor(SelfId, ev->Get()->DatabaseId, poolId, nullptr, WorkloadManagerConfig));
        }

        subscription.Subscribers.emplace(ev->Sender);
    }

    void RetryPoolSubscription(const TEvPrivate::TEvRetryPoolSubscription& ev) {
        auto it = PendingSubscriptions.find(ev.PoolId);
        if (it == PendingSubscriptions.end() || it->second.Fetcher != ev.Fetcher) {
            return;
        }

        it->second.Fetcher =
            TActivationContext::Register(CreatePoolFetcherActor(SelfId, ev.DatabaseId, ev.PoolId, nullptr, WorkloadManagerConfig));
    }

    void DoPlaceRequest(TEvPlaceRequestIntoPool::TPtr ev) {
        TString databaseId = ev->Get()->DatabaseId;
        PendingSessionIds.emplace(ev->Get()->SessionId);
        PendingRequests.emplace_back(std::move(ev));

        if (!EnabledResourcePoolsOnServerless && (TInstant::Now() - LastUpdateTime) > IDLE_DURATION) {
            TActivationContext::Register(CreateDatabaseFetcherActor(SelfId, DatabaseIdToDatabase(databaseId)));
        } else if (!DatabaseUnsupported) {
            StartPendingRequests();
        } else {
            ReplyContinueError(Ydb::StatusIds::UNSUPPORTED, { NYql::TIssue(TStringBuilder() << "Unsupported database: " << databaseId) });
        }
    }

    void UpdatePoolInfo(const TEvPrivate::TEvFetchPoolResponse::TPtr& ev, NActors::TActorId poolHandler) {
        const TString& poolId = ev->Get()->PoolId;
        auto it = PendingSubscriptions.find(poolId);
        if (it == PendingSubscriptions.end() || it->second.Fetcher != ev->Sender) {
            return;
        }

        const auto& subscribers = it->second.Subscribers;
        if (ev->Get()->Status == Ydb::StatusIds::SUCCESS && poolHandler) {
            TActivationContext::Send(
                poolHandler, NActors::MakeEventUnique<TEvPrivate::TEvUpdatePoolSubscription>(ev->Get()->PathId, subscribers));
        } else if (ev->Get()->Status == Ydb::StatusIds::NOT_FOUND) {
            const TString& databaseId = ev->Get()->DatabaseId;
            for (const auto& subscriber : subscribers) {
                TActivationContext::Send(
                    subscriber, NActors::MakeEventUnique<TEvUpdatePoolInfo>(databaseId, poolId, std::nullopt, std::nullopt));
            }
        } else {
            // A failed fetch does not confirm deletion. Keep subscribers until an authoritative result arrives.
            TActivationContext::Schedule(POOL_SUBSCRIPTION_RETRY_DELAY,
                IEventHandle::Create(
                    SelfId, SelfId, NActors::NewEvent<TEvPrivate::TEvRetryPoolSubscription>(ev->Get()->DatabaseId, poolId, ev->Sender)));
            return;
        }
        PendingSubscriptions.erase(it);
    }

    void UpdateDatabaseInfo(const TEvFetchDatabaseResponse::TPtr& ev) {
        DatabaseUnsupported = ev->Get()->Status == Ydb::StatusIds::UNSUPPORTED;
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            ReplyContinueError(ev->Get()->Status, GroupIssues(ev->Get()->Issues, "Failed to fetch database info"));
            return;
        }

        if (Serverless != ev->Get()->Serverless) {
            TActivationContext::Send(
                NKqp::MakeKqpProxyID(SelfId.NodeId()), NActors::MakeEventUnique<NKqp::TEvKqp::TEvUpdateDatabaseInfo>(
                                                           ev->Get()->Database, ev->Get()->DatabaseId, ev->Get()->Serverless));
        }

        LastUpdateTime = TInstant::Now();
        Serverless = ev->Get()->Serverless;
        StartPendingRequests();
    }

    void RemovePendingSession(const TString& sessionId, std::function<void(TEvCleanupRequest::TPtr)> callback) {
        for (auto& event : PendingCancelRequests[sessionId]) {
            callback(std::move(event));
        }
        PendingCancelRequests.erase(sessionId);
        PendingSessionIds.erase(sessionId);
    }

private:
    void StartPendingRequests() {
        if (!EnabledResourcePoolsOnServerless && Serverless) {
            ReplyContinueError(Ydb::StatusIds::UNSUPPORTED,
                { NYql::TIssue("Resource pools are disabled for serverless domains. Please contact your system administrator to enable it") });
            return;
        }

        for (auto& ev : PendingRequests) {
            TActivationContext::Register(CreatePoolResolverActor(std::move(ev), HasDefaultPool, WorkloadManagerConfig));
        }
        PendingRequests.clear();
    }

    void ReplyContinueError(Ydb::StatusIds::StatusCode status, NYql::TIssues issues) {
        for (const auto& ev : PendingRequests) {
            RemovePendingSession(ev->Get()->SessionId, [actorSystem = TActivationContext::ActorSystem()](TEvCleanupRequest::TPtr event) {
                actorSystem->Send(
                    event->Sender, NActors::NewEvent<TEvCleanupResponse>(Ydb::StatusIds::NOT_FOUND,
                                       NYql::TIssues{ NYql::TIssue(TStringBuilder() << "Pool " << event->Get()->PoolId << " not found") }));
            });
            TActivationContext::Send(ev->Sender,
                NActors::MakeEventUnique<TEvContinueRequest>(ev->Get()->QueryId, status, TString{}, NResourcePool::TPoolSettings{}, issues));
        }
        PendingRequests.clear();
    }
};

struct TPoolState {
    NActors::TActorId PoolHandler;

    std::queue<TEvPrivate::TEvResolvePoolResponse::TPtr> PendingRequests = {};
    bool WaitingInitialization = false;
    bool PlaceRequestRunning = false;
    std::optional<TActorId> NewPoolHandler = std::nullopt;
    std::unordered_set<TActorId> PreviousPoolHandlers = {};

    // Previous handlers still report completions after a handler switch.
    ui64 InFlightRequests = 0;
    TInstant LastUpdateTime = TInstant::Now();

    void UpdateHandler() {
        if (PlaceRequestRunning || WaitingInitialization || !NewPoolHandler) {
            return;
        }

        TActivationContext::Send(PoolHandler, NActors::MakeEventUnique<TEvPrivate::TEvStopPoolHandler>(false));
        PreviousPoolHandlers.insert(PoolHandler);
        PoolHandler = *NewPoolHandler;
        NewPoolHandler = std::nullopt;
    }

    void StartPlaceRequest() {
        if (PlaceRequestRunning || PendingRequests.empty()) {
            return;
        }

        PlaceRequestRunning = true;
        InFlightRequests++;
        TActivationContext::Send(PendingRequests.front()->Forward(PoolHandler));
        PendingRequests.pop();
    }

    void OnRequestFinished() {
        Y_ENSURE(InFlightRequests);
        InFlightRequests--;
        LastUpdateTime = TInstant::Now();
    }

    void DoCleanupRequest(TEvCleanupRequest::TPtr event) {
        for (const auto& poolHandler : PreviousPoolHandlers) {
            TActivationContext::Send(poolHandler, NActors::MakeEventUnique<TEvCleanupRequest>(event->Get()->DatabaseId, event->Get()->SessionId,
                                                      event->Get()->PoolId, event->Get()->Duration, event->Get()->CpuConsumed));
        }
        TActivationContext::Send(event->Forward(PoolHandler));
    }
};

struct TCpuQuotaManagerState {
    TCpuQuotaManager CpuQuotaManager;
    bool CpuLoadRequestRunning = false;
    TInstant CpuLoadRequestTime = TInstant::Zero();

    TCpuQuotaManagerState(NMonitoring::TDynamicCounterPtr subComponent)
        : CpuQuotaManager(TDuration::Seconds(1), TDuration::Seconds(10), IDLE_DURATION, 0.1, true, 0, subComponent)
    {
    }

    void RequestCpuQuota(TActorId poolHandler, double maxClusterLoad, ui64 coockie) {
        auto response = CpuQuotaManager.RequestCpuQuota(0.0, maxClusterLoad);

        bool quotaAccepted = response.Status == NYdb::EStatus::SUCCESS;
        TActivationContext::Send(poolHandler,
            NActors::MakeEventUnique<TEvPrivate::TEvCpuQuotaResponse>(quotaAccepted, maxClusterLoad, std::move(response.Issues)), 0, coockie);

        // Schedule notification
        if (!quotaAccepted) {
            if (auto it = HandlersLimits.find(poolHandler); it != HandlersLimits.end()) {
                PendingHandlers[it->second].erase(poolHandler);
            }
            HandlersLimits[poolHandler] = maxClusterLoad;
            PendingHandlers[maxClusterLoad].insert(poolHandler);
        }
    }

    void UpdateCpuLoad(double instantLoad, ui64 cpuNumber, bool success) {
        CpuQuotaManager.UpdateCpuLoad(instantLoad, cpuNumber, success);
        CheckPendingQueue();
    }

    void AdjustCpuQuota(TDuration duration, double cpuSecondsConsumed) {
        CpuQuotaManager.AdjustCpuQuota(0.0, duration, cpuSecondsConsumed);
        CheckPendingQueue();
    }

    std::optional<TDuration> GetCpuLoadRequestDelay() {
        if (CpuLoadRequestRunning) {
            return std::nullopt;
        }

        auto requestTime = CpuQuotaManager.GetMonitoringRequestTime();
        if (!CpuLoadRequestTime || CpuLoadRequestTime > requestTime) {
            CpuLoadRequestTime = requestTime;
            return CpuLoadRequestTime - TInstant::Now();
        }
        return std::nullopt;
    }

    void CleanupHandler(TActorId poolHandler) {
        if (auto it = HandlersLimits.find(poolHandler); it != HandlersLimits.end()) {
            PendingHandlers[it->second].erase(poolHandler);
            HandlersLimits.erase(it);
        }
    }

private:
    void CheckPendingQueue() {
        while (!PendingHandlers.empty()) {
            const auto& [maxClusterLoad, poolHandlers] = *PendingHandlers.begin();
            if (!CpuQuotaManager.HasCpuQuota(maxClusterLoad)) {
                break;
            }

            for (const TActorId& poolHandler : poolHandlers) {
                TActivationContext::Send(poolHandler, std::make_unique<TEvPrivate::TEvRefreshPoolState>());
                HandlersLimits.erase(poolHandler);
            }
            PendingHandlers.erase(PendingHandlers.begin());
        }
    }

private:
    std::map<double, std::unordered_set<TActorId>> PendingHandlers;
    std::unordered_map<TActorId, double> HandlersLimits;
};

}   // namespace NKikimr::NWorkloadManager
