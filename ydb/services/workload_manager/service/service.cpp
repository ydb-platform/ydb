#include "service.h"
#include "workload_service_impl.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/path.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/mind/tenant_node_enumeration.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/workload_manager_config.pb.h>

#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/tables/table_queries.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NActors;

class TWorkloadService: public TActorBootstrapped<TWorkloadService> {
    struct TCounters {
        const NMonitoring::TDynamicCounterPtr Counters;

        NMonitoring::TDynamicCounters::TCounterPtr ActivePools;

        TCounters(NMonitoring::TDynamicCounterPtr counters)
            : Counters(counters)
        {
            Register();
        }

    private:
        void Register() {
            ActivePools = Counters->GetCounter("ActivePools", false);
        }
    };

    enum class ETablesCreationStatus {
        Cleanup,
        NotStarted,
        Pending,
        Finished,
    };

    enum class EWakeUp {
        IdleCheck,
        StartCpuLoadRequest,
        StartNodeInfoRequest
    };

public:
    explicit TWorkloadService(NMonitoring::TDynamicCounterPtr counters)
        : Counters(counters)
    {
    }

    void Bootstrap() {
        Become(&TWorkloadService::MainState);

        // Subscribe for FeatureFlags and WorkloadManagerConfig
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({ (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem,
                (ui32)NKikimrConsole::TConfigItem::WorkloadManagerConfigItem }), IEventHandle::FlagTrackDelivery);

        CpuQuotaManager = std::make_unique<TCpuQuotaManagerState>(Counters.Counters->GetSubgroup("subcomponent", "CpuQuotaManager"));

        WorkloadManagerConfig = AppData()->WorkloadManagerConfig;
        EnabledResourcePools = AppData()->FeatureFlags.GetEnableResourcePools() || WorkloadManagerConfig.GetEnabled();
        EnabledResourcePoolsOnServerless = AppData()->FeatureFlags.GetEnableResourcePoolsOnServerless() || WorkloadManagerConfig.GetEnabled();
        EnableResourcePoolsCounters = AppData()->FeatureFlags.GetEnableResourcePoolsCounters();
        if (EnabledResourcePools) {
            InitializeWorkloadService();
        }
    }

    void HandlePoison() {
        LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Got poison, stop workload service");

        // Unsubscribe from all scheme cache watches
        for (const auto& [_, databaseState] : DatabaseToState) {
            if (databaseState.WatchKey) {
                Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(databaseState.WatchKey));
            }
        }

        for (const auto& [_, poolState] : PoolIdToState) {
            Send(poolState.PoolHandler, new TEvents::TEvPoison());
            if (poolState.NewPoolHandler) {
                Send(*poolState.NewPoolHandler, new TEvents::TEvPoison());
            }
        }

        PassAway();
    }

    void HandleSetConfigSubscriptionResponse() const {
        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Subscribed for config changes");
    }

    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
        const auto& event = ev->Get()->Record;

        WorkloadManagerConfig = event.GetConfig().GetWorkloadManagerConfig();
        EnabledResourcePools = event.GetConfig().GetFeatureFlags().GetEnableResourcePools() || WorkloadManagerConfig.GetEnabled();
        EnabledResourcePoolsOnServerless =
            event.GetConfig().GetFeatureFlags().GetEnableResourcePoolsOnServerless() || WorkloadManagerConfig.GetEnabled();
        EnableResourcePoolsCounters = event.GetConfig().GetFeatureFlags().GetEnableResourcePoolsCounters();
        // TODO: On disable, clear WM pool policy and subscriptions in the scheduler, preserving live query accounting.
        // Ignore late updates from old subscriptions and rediscover pools on enable as on first startup.
        if (EnabledResourcePools) {
            LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Resource pools was enabled");
            InitializeWorkloadService();
        } else {
            LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Resource pools was disabled");
        }

        auto responseEvent = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationResponse>(event);
        Send(ev->Sender, responseEvent.release(), IEventHandle::FlagTrackDelivery, ev->Cookie);
    }

    void Handle(TEvTenantNodeEnumerator::TEvLookupResult::TPtr& ev) {
        if (!ev->Get()->Success) {
            LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to discover tenant nodes");
            return;
        }

        NodeCount = ev->Get()->AssignedNodes.size();
        ScheduleNodeInfoRequest();

        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Updated node info, node count: " << NodeCount);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) const {
        switch (ev->Get()->SourceType) {
            case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
                LOG_CRIT_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to deliver subscription request to config dispatcher");
                break;

            case NConsole::TEvConsole::EvConfigNotificationResponse:
                LOG_ERROR_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to deliver config notification response");
                break;

            case TEvInterconnect::EvListNodes:
                LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to deliver list nodes request");
                ScheduleNodeInfoRequest();
                break;

            default:
                LOG_ERROR_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Undelivered event with unexpected source type: " << ev->Get()->SourceType);
                break;
        }
    }

    void Handle(TEvSubscribeOnPoolChanges::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        if (!EnabledResourcePools) {
            Send(ev->Sender, new TEvUpdatePoolInfo(databaseId, poolId, std::nullopt, std::nullopt));
            return;
        }

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Received subscription request, DatabaseId: " << databaseId << ", PoolId: " << poolId);
        GetOrCreateDatabaseState(databaseId)->DoSubscribeRequest(std::move(ev));
    }

    void Handle(TEvPlaceRequestIntoPool::TPtr& ev) {
        const TActorId& workerActorId = ev->Sender;
        if (!EnabledResourcePools) {
            ReplyContinueError(workerActorId, ev->Get()->QueryId, Ydb::StatusIds::UNSUPPORTED,
                "Workload manager is disabled. Please contact your system administrator to enable it");
            return;
        }

        const TString& databaseId = ev->Get()->DatabaseId;
        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Received new request from " << workerActorId << ", DatabaseId: " << databaseId << ", PoolId: " << ev->Get()->PoolId
                                           << ", SessionId: " << ev->Get()->SessionId);
        GetOrCreateDatabaseState(databaseId)->DoPlaceRequest(std::move(ev));
    }

    void Handle(TEvCleanupRequest::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        const TString& sessionId = ev->Get()->SessionId;
        if (GetOrCreateDatabaseState(databaseId)->PendingSessionIds.contains(sessionId)) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Finished request with worker actor " << ev->Sender << ", wait for place request, DatabaseId: " << databaseId
                                                        << ", PoolId: " << poolId << ", SessionId: " << ev->Get()->SessionId);
            GetOrCreateDatabaseState(databaseId)->PendingCancelRequests[sessionId].emplace_back(std::move(ev));
            return;
        }

        auto poolState = GetPoolState(databaseId, poolId);
        if (!poolState) {
            ReplyCleanupError(ev->Sender, Ydb::StatusIds::NOT_FOUND, TStringBuilder() << "Pool " << poolId << " not found");
            return;
        }

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Finished request with worker actor " << ev->Sender << ", DatabaseId: " << databaseId << ", PoolId: " << poolId
                                                    << ", SessionId: " << ev->Get()->SessionId);
        poolState->DoCleanupRequest(std::move(ev));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        switch (static_cast<EWakeUp>(ev->Get()->Tag)) {
            case EWakeUp::IdleCheck:
                RunIdleCheck();
                break;

            case EWakeUp::StartCpuLoadRequest:
                RunCpuLoadRequest();
                break;

            case EWakeUp::StartNodeInfoRequest:
                RunNodeInfoRequest();
                break;
        }
    }

    STRICT_STFUNC(MainState,
        sFunc(TEvents::TEvPoison, HandlePoison);
        sFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, HandleSetConfigSubscriptionResponse);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        hFunc(TEvTenantNodeEnumerator::TEvLookupResult, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);

        hFunc(TEvSubscribeOnPoolChanges, Handle);
        hFunc(TEvPlaceRequestIntoPool, Handle);
        hFunc(TEvCleanupRequest, Handle);
        hFunc(TEvents::TEvWakeup, Handle);

        hFunc(TEvFetchDatabaseResponse, Handle);
        hFunc(TEvPrivate::TEvFetchPoolResponse, Handle);
        hFunc(TEvPrivate::TEvRetryPoolSubscription, Handle);
        hFunc(TEvPrivate::TEvResolvePoolResponse, Handle);
        hFunc(TEvPrivate::TEvPlaceRequestIntoPoolResponse, Handle);
        hFunc(TEvPrivate::TEvNodesInfoRequest, Handle);
        hFunc(TEvPrivate::TEvRefreshPoolState, Handle);
        hFunc(TEvPrivate::TEvCpuQuotaRequest, Handle);
        hFunc(TEvPrivate::TEvFinishRequestInPool, Handle);
        hFunc(TEvPrivate::TEvPrepareTablesRequest, Handle);
        hFunc(TEvPrivate::TEvCleanupTablesFinished, Handle);
        hFunc(TEvPrivate::TEvTablesCreationFinished, Handle);
        hFunc(TEvPrivate::TEvCpuLoadResponse, Handle);
        hFunc(TEvPrivate::TEvResignPoolHandler, Handle);
        hFunc(TEvPrivate::TEvStopPoolHandlerResponse, Handle);
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted, Handle);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable);
    )

private:
    ///
    /// Fetches database metadata and subscribes to Scheme Cache Watch via db's PathId.
    ///
    void Handle(TEvFetchDatabaseResponse::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;

        if (ev->Get()->Status == Ydb::StatusIds::SUCCESS) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Successfully fetched database info, DatabaseId: " << databaseId << ", Serverless: " << ev->Get()->Serverless
                                                                     << ", PathId: " << ev->Get()->PathId);

            // Subscribe to scheme cache watch for this PathId
            auto databaseState = GetOrCreateDatabaseState(databaseId);

            if (!databaseState->WatchKey) {
                databaseState->WatchKey = ++FreeWatchKey;
                auto subscribeEvent = new TEvTxProxySchemeCache::TEvWatchPathId(ev->Get()->PathId, databaseState->WatchKey);

                Send(MakeSchemeCacheID(), subscribeEvent);

                LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Subscribed to scheme cache watch for database: " << databaseId << ", PathId: " << ev->Get()->PathId
                                                                        << ", WatchKey: " << databaseState->WatchKey);
            }
        } else {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to fetch database info, DatabaseId: " << databaseId << ", Status: " << ev->Get()->Status
                                                                << ", Issues: " << ev->Get()->Issues.ToOneLineString());
        }

        GetOrCreateDatabaseState(databaseId)->UpdateDatabaseInfo(ev);
    }

    ///
    /// Handles database deletion to prevent stale PathId mismatch on recreation.
    ///
    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev) {
        const TString& databasePath = ev->Get()->Path;
        LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Database deleted: " << databasePath << ". Cleaning all related states.");

        // Find all database states for this path
        std::vector<TString> databaseIdsToRemove;
        for (const auto& [databaseId, databaseState] : DatabaseToState) {
            if (DatabaseIdToDatabase(databaseId) == databasePath) {
                databaseIdsToRemove.push_back(databaseId);
            }
        }

        // Cleaning all pools and database state for each matching database ID
        for (const TString& databaseId : databaseIdsToRemove) {
            LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Removing database state for: " << databaseId);
            CleanupDatabasePools(databaseId);
            DatabaseToState.erase(databaseId);
        }
    }

    ///
    /// Stops all active pool handlers and clears database state.
    ///
    void CleanupDatabasePools(const TString& databaseId) {
        std::vector<TString> poolsToRemove;
        const TString prefix = CanonizePath(databaseId) + "/";

        for (const auto& [poolKey, poolState] : PoolIdToState) {
            if (poolKey.StartsWith(prefix)) {
                LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Cleaning pool handler for: " << poolKey);
                Send(poolState.PoolHandler, new TEvPrivate::TEvStopPoolHandler(true));

                if (poolState.NewPoolHandler) {
                    Send(*poolState.NewPoolHandler, new TEvPrivate::TEvStopPoolHandler(true));
                }

                for (const auto& previousHandler : poolState.PreviousPoolHandlers) {
                    Send(previousHandler, new TEvPrivate::TEvStopPoolHandler(true));
                }

                poolsToRemove.push_back(poolKey);
            }
        }

        for (const auto& poolKey : poolsToRemove) {
            Counters.ActivePools->Dec();
            PoolIdToState.erase(poolKey);
        }
    }

    void Handle(TEvPrivate::TEvFetchPoolResponse::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;

        TActorId poolHandler;
        if (ev->Get()->Status == Ydb::StatusIds::SUCCESS) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Successfully fetched pool: " << poolId << ", DatabaseId: " << databaseId);
            poolHandler = GetOrCreatePoolState(databaseId, poolId, ev->Get()->PoolConfig)->PoolHandler;
        } else {
            LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to fetch pool: " << poolId << ", database id: " << databaseId << ", status: " << ev->Get()->Status
                                           << ", issues: " << ev->Get()->Issues.ToOneLineString());
        }

        GetOrCreateDatabaseState(databaseId)->UpdatePoolInfo(ev, poolHandler);
    }

    void Handle(TEvPrivate::TEvRetryPoolSubscription::TPtr& ev) {
        auto it = DatabaseToState.find(ev->Get()->DatabaseId);
        if (it != DatabaseToState.end()) {
            it->second.RetryPoolSubscription(*ev->Get());
        }
    }

    void Handle(TEvPrivate::TEvResolvePoolResponse::TPtr& ev) {
        const auto& event = ev->Get()->Event;
        const TString& databaseId = event->Get()->DatabaseId;
        auto databaseState = GetOrCreateDatabaseState(databaseId);
        if (ev->Get()->DefaultPoolCreated) {
            databaseState->HasDefaultPool = true;
        }

        const TString& poolId = event->Get()->PoolId;
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            databaseState->RemovePendingSession(event->Get()->SessionId, [this](TEvCleanupRequest::TPtr event) {
                ReplyCleanupError(event->Sender, Ydb::StatusIds::NOT_FOUND, TStringBuilder() << "Pool " << event->Get()->PoolId << " not found");
            });
            ReplyContinueError(event->Sender, event->Get()->QueryId, ev->Get()->Status, ev->Get()->Issues);
            return;
        }

        LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Successfully fetched pool " << poolId << ", DatabaseId: " << databaseId << ", SessionId: " << event->Get()->SessionId);

        auto poolState = GetOrCreatePoolState(databaseId, poolId, ev->Get()->PoolConfig);
        poolState->PendingRequests.emplace(std::move(ev));
        poolState->StartPlaceRequest();
    }

    void Handle(TEvPrivate::TEvPlaceRequestIntoPoolResponse::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        const TString& sessionId = ev->Get()->SessionId;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Request placed into pool, DatabaseId: " << databaseId << ", PoolId: " << poolId << ", SessionId: " << sessionId);

        auto poolState = GetPoolState(databaseId, poolId);
        GetOrCreateDatabaseState(databaseId)->RemovePendingSession(sessionId, [this, poolState](TEvCleanupRequest::TPtr event) {
            if (poolState) {
                poolState->DoCleanupRequest(std::move(event));
            } else {
                ReplyCleanupError(event->Sender, Ydb::StatusIds::NOT_FOUND, TStringBuilder() << "Pool " << event->Get()->PoolId << " not found");
            }
        });

        if (poolState) {
            poolState->PlaceRequestRunning = false;
            poolState->UpdateHandler();
            poolState->StartPlaceRequest();
        }
    }

    void Handle(TEvPrivate::TEvNodesInfoRequest::TPtr& ev) const {
        Send(ev->Sender, new TEvPrivate::TEvNodesInfoResponse(NodeCount));
    }

    void Handle(TEvPrivate::TEvRefreshPoolState::TPtr& ev) {
        const auto& event = ev->Get()->Record;
        const TString& databaseId = event.GetDatabase();
        const TString& poolId = event.GetPoolId();
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Got remote refresh request, DatabaseId: " << databaseId << ", PoolId: " << poolId << ", NodeId: " << ev->Sender.NodeId());

        if (auto poolState = GetPoolState(databaseId, poolId)) {
            Send(ev->Forward(poolState->PoolHandler));
        }
    }

    void Handle(TEvPrivate::TEvCpuQuotaRequest::TPtr& ev) {
        const TActorId& poolHandler = ev->Sender;
        const double maxClusterLoad = ev->Get()->MaxClusterLoad;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Requested cpu quota from handler " << poolHandler << ", MaxClusterLoad: " << maxClusterLoad);

        CpuQuotaManager->RequestCpuQuota(poolHandler, maxClusterLoad, ev->Cookie);
        ScheduleCpuLoadRequest();
    }

    void Handle(TEvPrivate::TEvFinishRequestInPool::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Request finished in pool, DatabaseId: " << databaseId << ", PoolId: " << poolId << ", Duration: " << ev->Get()->Duration
                                                       << ", CpuConsumed: " << ev->Get()->CpuConsumed
                                                       << ", AdjustCpuQuota: " << ev->Get()->AdjustCpuQuota);

        if (auto poolState = GetPoolState(databaseId, poolId)) {
            poolState->OnRequestFinished();
        }
        if (ev->Get()->AdjustCpuQuota) {
            CpuQuotaManager->AdjustCpuQuota(ev->Get()->Duration, ev->Get()->CpuConsumed.SecondsFloat());
            ScheduleCpuLoadRequest();
        }
    }

    void Handle(TEvPrivate::TEvPrepareTablesRequest::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Got create teables request, DatabaseId: " << databaseId << ", PoolId: " << poolId);

        auto poolState = GetPoolState(databaseId, poolId);
        if (!poolState) {
            return;
        }

        if (TablesCreationStatus == ETablesCreationStatus::Finished) {
            Send(poolState->PoolHandler, new TEvPrivate::TEvTablesCreationFinished(true, {}));
        } else {
            poolState->WaitingInitialization = true;
            PendingHandlers.emplace(GetPoolKey(databaseId, poolId));
            PrepareWorkloadServiceTables();
        }
    }

    void Handle(TEvPrivate::TEvCleanupTablesFinished::TPtr& ev) {
        if (ev->Get()->Success) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Cleanup completed, tables exists: " << ev->Get()->TablesExists);
        } else {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to cleanup tables, issues: " << ev->Get()->Issues.ToOneLineString());
        }

        TablesCreationStatus = ETablesCreationStatus::NotStarted;
        if (ev->Get()->TablesExists) {
            TablesCreationStatus = ETablesCreationStatus::Finished;
            OnTabelsCreated(true);
        } else {
            PrepareWorkloadServiceTables();
        }
    }

    void Handle(TEvPrivate::TEvTablesCreationFinished::TPtr& ev) {
        TablesCreationStatus = ev->Get()->Success ? ETablesCreationStatus::Finished : ETablesCreationStatus::NotStarted;

        if (ev->Get()->Success) {
            LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Succefully created tables, send response to handlers");
            OnTabelsCreated(true);
            return;
        }

        LOG_ERROR_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to create tables, issues: " << ev->Get()->Issues.ToOneLineString());
        NYql::TIssues issues = GroupIssues(ev->Get()->Issues, "Failed to create workload service tables");
        OnTabelsCreated(false, issues);
    }

    void Handle(TEvPrivate::TEvCpuLoadResponse::TPtr& ev) {
        const bool success = ev->Get()->Status == Ydb::StatusIds::SUCCESS;
        if (!success) {
            LOG_ERROR_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Failed to fetch cpu load " << ev->Get()->Status << ", issues: " << ev->Get()->Issues.ToOneLineString());
        } else {
            LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Succesfully fetched cpu load: " << 100.0 * ev->Get()->InstantLoad << "%, cpu number: " << ev->Get()->CpuNumber);
        }

        CpuQuotaManager->CpuLoadRequestRunning = false;
        CpuQuotaManager->UpdateCpuLoad(ev->Get()->InstantLoad, ev->Get()->CpuNumber, success);
        ScheduleCpuLoadRequest();
    }

    void Handle(TEvPrivate::TEvResignPoolHandler::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Got resign request, DatabaseId: " << databaseId << ", PoolId: " << poolId);

        if (auto poolState = GetPoolState(databaseId, poolId)) {
            if (poolState->NewPoolHandler) {
                Send(*poolState->NewPoolHandler, new TEvPrivate::TEvStopPoolHandler(false));
            }
            poolState->NewPoolHandler = ev->Get()->NewHandler;
            poolState->UpdateHandler();
        }
    }

    void Handle(TEvPrivate::TEvStopPoolHandlerResponse::TPtr& ev) {
        const TString& databaseId = ev->Get()->DatabaseId;
        const TString& poolId = ev->Get()->PoolId;
        LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Got stop pool handler response, DatabaseId: " << databaseId << ", PoolId: " << poolId);

        Counters.ActivePools->Dec();
        if (auto poolState = GetPoolState(databaseId, poolId)) {
            poolState->PreviousPoolHandlers.erase(ev->Sender);
        }
    }

private:
    void InitializeWorkloadService() {
        if (ServiceInitialized) {
            return;
        }
        ServiceInitialized = true;

        LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Started workload service initialization");
        Register(CreateCleanupTablesActor());
        RunNodeInfoRequest();
    }

    void PrepareWorkloadServiceTables() {
        if (PendingHandlers.empty()) {
            return;
        }

        if (TablesCreationStatus == ETablesCreationStatus::NotStarted) {
            LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Started workload service tables creation");
            TablesCreationStatus = ETablesCreationStatus::Pending;
            Register(CreateTablesCreator());
        }
    }

    void OnTabelsCreated(bool success, NYql::TIssues issues = {}) {
        for (const TString& poolKey : PendingHandlers) {
            auto poolState = GetPoolState(poolKey);
            if (!poolState) {
                continue;
            }

            Send(poolState->PoolHandler, new TEvPrivate::TEvTablesCreationFinished(success, issues));
            poolState->WaitingInitialization = false;
            poolState->UpdateHandler();
        }
        PendingHandlers.clear();
    }

    void ScheduleIdleCheck() {
        if (IdleChecksStarted) {
            return;
        }
        IdleChecksStarted = true;

        Schedule(IDLE_DURATION / 2, new TEvents::TEvWakeup(static_cast<ui64>(EWakeUp::IdleCheck)));
    }

    void RunIdleCheck() {
        IdleChecksStarted = false;

        std::vector<TString> poolsToDelete;
        poolsToDelete.reserve(PoolIdToState.size());
        for (const auto& [poolKey, poolState] : PoolIdToState) {
            if (!poolState.InFlightRequests && TInstant::Now() - poolState.LastUpdateTime > IDLE_DURATION && poolState.PendingRequests.empty()) {
                CpuQuotaManager->CleanupHandler(poolState.PoolHandler);
                Send(poolState.PoolHandler, new TEvPrivate::TEvStopPoolHandler(true));
                poolsToDelete.emplace_back(poolKey);
            }
        }
        for (const auto& poolKey : poolsToDelete) {
            PoolIdToState.erase(poolKey);
        }

        if (!PoolIdToState.empty()) {
            ScheduleIdleCheck();
        }
    }

    void ScheduleCpuLoadRequest() const {
        auto delay = CpuQuotaManager->GetCpuLoadRequestDelay();
        if (!delay) {
            return;
        }

        if (*delay) {
            Schedule(*delay, new TEvents::TEvWakeup(static_cast<ui64>(EWakeUp::StartCpuLoadRequest)));
        } else {
            RunCpuLoadRequest();
        }
    }

    void RunCpuLoadRequest() const {
        if (CpuQuotaManager->CpuLoadRequestRunning) {
            return;
        }

        CpuQuotaManager->CpuLoadRequestTime = TInstant::Zero();
        if (CpuQuotaManager->CpuQuotaManager.GetMonitoringRequestDelay()) {
            ScheduleCpuLoadRequest();
            return;
        }

        CpuQuotaManager->CpuLoadRequestRunning = true;
        Register(CreateCpuLoadFetcherActor(SelfId()));
    }

    void ScheduleNodeInfoRequest() const {
        Schedule(IDLE_DURATION * 2, new TEvents::TEvWakeup(static_cast<ui64>(EWakeUp::StartNodeInfoRequest)));
    }

    void RunNodeInfoRequest() const {
        Register(CreateTenantNodeEnumerationLookup(SelfId(), AppData()->TenantName));
    }

private:
    void ReplyContinueError(const TActorId& replyActorId, ui64 queryId, Ydb::StatusIds::StatusCode status, const TString& message) const {
        ReplyContinueError(replyActorId, queryId, status, { NYql::TIssue(message) });
    }

    void ReplyContinueError(const TActorId& replyActorId, ui64 queryId, Ydb::StatusIds::StatusCode status, NYql::TIssues issues) const {
        if (status == Ydb::StatusIds::UNSUPPORTED) {
            LOG_TRACE_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Reply unsupported to " << replyActorId << ": " << issues.ToOneLineString());
        } else {
            LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Reply continue error " << status << " to " << replyActorId << ": " << issues.ToOneLineString());
        }
        Send(replyActorId, new TEvContinueRequest(queryId, status, {}, {}, std::move(issues)));
    }

    void ReplyCleanupError(const TActorId& replyActorId, Ydb::StatusIds::StatusCode status, const TString& message) const {
        LOG_WARN_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Reply cleanup error " << status << " to " << replyActorId << ": " << message);
        Send(replyActorId, new TEvCleanupResponse(status, { NYql::TIssue(message) }));
    }

    TDatabaseState* GetOrCreateDatabaseState(TString databaseId) {
        auto databaseIt = DatabaseToState.find(databaseId);

        if (databaseIt != DatabaseToState.end()) {
            return &databaseIt->second;
        }

        LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Creating new database state for id " << databaseId);
        return &DatabaseToState
                    .insert(
                        { databaseId, TDatabaseState{ .SelfId = SelfId(), .EnabledResourcePoolsOnServerless = EnabledResourcePoolsOnServerless,
                                          .WorkloadManagerConfig = WorkloadManagerConfig } })
                    .first->second;
    }

    TPoolState* GetOrCreatePoolState(const TString& databaseId, const TString& poolId, const NResourcePool::TPoolSettings& poolConfig) {
        const auto& poolKey = GetPoolKey(databaseId, poolId);
        if (auto poolState = GetPoolState(poolKey)) {
            return poolState;
        }

        LOG_INFO_S(*TlsActivationContext, NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] " << LogPrefix() << "Creating new handler for pool " << poolKey);

        const auto poolHandler = Register(CreatePoolHandlerActor(
            databaseId, poolId, poolConfig, EnableResourcePoolsCounters ? Counters.Counters : MakeIntrusive<NMonitoring::TDynamicCounters>()));
        const auto poolState = &PoolIdToState.insert({ poolKey, TPoolState{ .PoolHandler = poolHandler } }).first->second;

        Counters.ActivePools->Inc();
        ScheduleIdleCheck();

        return poolState;
    }

    TPoolState* GetPoolState(const TString& databaseId, const TString& poolId) {
        return GetPoolState(GetPoolKey(databaseId, poolId));
    }

    TPoolState* GetPoolState(const TString& key) {
        auto poolIt = PoolIdToState.find(key);
        if (poolIt != PoolIdToState.end()) {
            return &poolIt->second;
        }
        return nullptr;
    }

    TString LogPrefix() const {
        return "[Service] ";
    }

private:
    TCounters Counters;

    bool EnabledResourcePools = false;
    bool EnabledResourcePoolsOnServerless = false;
    bool EnableResourcePoolsCounters = false;
    bool ServiceInitialized = false;
    bool IdleChecksStarted = false;
    NKikimrConfig::TWorkloadManagerConfig WorkloadManagerConfig;
    ETablesCreationStatus TablesCreationStatus = ETablesCreationStatus::Cleanup;
    std::unordered_set<TString> PendingHandlers;   // DatabaseID/PoolID
    ui32 FreeWatchKey = 0;

    std::unordered_map<TString, TDatabaseState> DatabaseToState;   // DatabaseID to state
    std::unordered_map<TString, TPoolState> PoolIdToState;   // DatabaseID/PoolID to state
    std::unique_ptr<TCpuQuotaManagerState> CpuQuotaManager;
    ui32 NodeCount = 0;
};

}   // anonymous namespace

IActor* CreateService(NMonitoring::TDynamicCounterPtr counters) {
    return new NWorkloadManager::TWorkloadService(counters);
}

NMonitoring::TDynamicCounterPtr GetWorkloadManagerCounters(NMonitoring::TDynamicCounterPtr rootCounters) {
    return GetServiceCounters(rootCounters, "kqp")->GetSubgroup("subsystem", "workload_manager");
}

}   // namespace NKikimr::NWorkloadManager
