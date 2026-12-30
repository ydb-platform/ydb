#pragma once

#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <ydb/services/workload_manager/events.h>

#include <util/string/builder.h>

namespace NKikimr::NWorkloadManager {

struct TPoolStateDescription {
    ui64 DelayedRequests = 0;
    ui64 RunningRequests = 0;

    ui64 AmountRequests() const;
};

struct TRequestKey {
    TString SessionId;
    ui64 PlacementId = 0;

    bool operator==(const TRequestKey&) const = default;

    TString ToString() const {
        return TStringBuilder() << SessionId << "/" << PlacementId;
    }
};

struct TEvPrivate {
    // Event ids
    enum EEv: ui32 {
        EvRefreshPoolState = EventSpaceBegin(NActors::TEvents::ES_PRIVATE),
        EvResolvePoolResponse,
        EvFetchPoolResponse,
        EvCreatePoolResponse,
        EvPrepareTablesRequest,
        EvPlaceRequestIntoPoolResponse,
        EvFinishRequestInPool,
        EvResignPoolHandler,
        EvStopPoolHandler,
        EvStopPoolHandlerResponse,
        EvCancelRequest,
        EvUpdatePoolSubscription,

        EvCpuQuotaRequest,
        EvCpuQuotaResponse,
        EvCpuLoadResponse,
        EvNodesInfoRequest,
        EvNodesInfoResponse,

        EvTablesCreationFinished,
        EvCleanupTableResponse,
        EvCleanupTablesFinished,
        EvRefreshPoolStateResponse,
        EvDelayRequestResponse,
        EvStartRequestResponse,
        EvCleanupRequestsResponse,

        EvRetryPoolSubscription,
        EvResourcePoolsEnabled,

        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE)");

    // Workload manager events
    struct TEvRefreshPoolState: public NActors::TEventPB<TEvRefreshPoolState, NKikimrKqp::TEvRefreshPoolState, EvRefreshPoolState> {};

    struct TEvResolvePoolResponse: public NActors::TEventLocal<TEvResolvePoolResponse, EvResolvePoolResponse> {
        TEvResolvePoolResponse(Ydb::StatusIds::StatusCode status, const NResourcePool::TPoolSettings& poolConfig, TPathId pathId,
            bool defaultPoolCreated, TEvPlaceRequestIntoPool::TPtr event, NYql::TIssues issues = {})
            : Status(status)
            , PoolConfig(poolConfig)
            , PathId(pathId)
            , DefaultPoolCreated(defaultPoolCreated)
            , Event(std::move(event))
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const NResourcePool::TPoolSettings PoolConfig;
        const TPathId PathId;
        const bool DefaultPoolCreated;
        TEvPlaceRequestIntoPool::TPtr Event;
        const NYql::TIssues Issues;
    };

    struct TEvFetchPoolResponse: public NActors::TEventLocal<TEvFetchPoolResponse, EvFetchPoolResponse> {
        TEvFetchPoolResponse(Ydb::StatusIds::StatusCode status, const TString& databaseId, const TString& poolId,
            const NResourcePool::TPoolSettings& poolConfig, TPathId pathId, NYql::TIssues issues)
            : Status(status)
            , DatabaseId(databaseId)
            , PoolId(poolId)
            , PoolConfig(poolConfig)
            , PathId(pathId)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const TString DatabaseId;
        const TString PoolId;
        const NResourcePool::TPoolSettings PoolConfig;
        const TPathId PathId;
        const NYql::TIssues Issues;
    };

    struct TEvResourcePoolsEnabled: public NActors::TEventLocal<TEvResourcePoolsEnabled, EvResourcePoolsEnabled> {
        TEvResourcePoolsEnabled(bool enabled, bool enabledOnServerless)
            : Enabled(enabled)
            , EnabledOnServerless(enabledOnServerless)
        {
        }

        const bool Enabled;
        const bool EnabledOnServerless;
    };

    struct TEvRetryPoolSubscription: public NActors::TEventLocal<TEvRetryPoolSubscription, EvRetryPoolSubscription> {
        TEvRetryPoolSubscription(const TString& databaseId, const TString& poolId, TActorId fetcher)
            : DatabaseId(databaseId)
            , PoolId(poolId)
            , Fetcher(fetcher)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
        const TActorId Fetcher;
    };

    struct TEvCreatePoolResponse: public NActors::TEventLocal<TEvCreatePoolResponse, EvCreatePoolResponse> {
        TEvCreatePoolResponse(Ydb::StatusIds::StatusCode status, NYql::TIssues issues)
            : Status(status)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const NYql::TIssues Issues;
    };

    struct TEvPrepareTablesRequest: public NActors::TEventLocal<TEvPrepareTablesRequest, EvPrepareTablesRequest> {
        TEvPrepareTablesRequest(const TString& databaseId, const TString& poolId)
            : DatabaseId(databaseId)
            , PoolId(poolId)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
    };

    struct TEvPlaceRequestIntoPoolResponse: public NActors::TEventLocal<TEvPlaceRequestIntoPoolResponse, EvPlaceRequestIntoPoolResponse> {
        TEvPlaceRequestIntoPoolResponse(const TString& databaseId, const TString& poolId, const TString& sessionId, bool registered)
            : DatabaseId(databaseId)
            , PoolId(poolId)
            , SessionId(sessionId)
            , Registered(registered)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
        const TString SessionId;
        const bool Registered;
    };

    struct TEvFinishRequestInPool: public NActors::TEventLocal<TEvFinishRequestInPool, EvFinishRequestInPool> {
        TEvFinishRequestInPool(const TString& databaseId, const TString& poolId, TDuration duration, TDuration cpuConsumed, bool adjustCpuQuota)
            : DatabaseId(databaseId)
            , PoolId(poolId)
            , Duration(duration)
            , CpuConsumed(cpuConsumed)
            , AdjustCpuQuota(adjustCpuQuota)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
        const TDuration Duration;
        const TDuration CpuConsumed;
        const bool AdjustCpuQuota;
    };

    struct TEvResignPoolHandler: public NActors::TEventLocal<TEvResignPoolHandler, EvResignPoolHandler> {
        TEvResignPoolHandler(const TString& databaseId, const TString& poolId, const TActorId& newHandler)
            : DatabaseId(databaseId)
            , PoolId(poolId)
            , NewHandler(newHandler)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
        const TActorId NewHandler;
    };

    struct TEvStopPoolHandler: public NActors::TEventLocal<TEvStopPoolHandler, EvStopPoolHandler> {
        explicit TEvStopPoolHandler(bool resetCounters)
            : ResetCounters(resetCounters)
        {
        }

        const bool ResetCounters;
    };

    struct TEvStopPoolHandlerResponse: public NActors::TEventLocal<TEvStopPoolHandlerResponse, EvStopPoolHandlerResponse> {
        TEvStopPoolHandlerResponse(const TString& databaseId, const TString& poolId)
            : DatabaseId(databaseId)
            , PoolId(poolId)
        {
        }

        const TString DatabaseId;
        const TString PoolId;
    };

    struct TEvCancelRequest: public NActors::TEventLocal<TEvCancelRequest, EvCancelRequest> {
        explicit TEvCancelRequest(const TString& sessionId)
            : SessionId(sessionId)
        {
        }

        const TString SessionId;
    };

    struct TEvUpdatePoolSubscription: public NActors::TEventLocal<TEvUpdatePoolSubscription, EvUpdatePoolSubscription> {
        explicit TEvUpdatePoolSubscription(TPathId pathId, const std::unordered_set<TActorId>& subscribers)
            : PathId(pathId)
            , Subscribers(subscribers)
        {
        }

        const TPathId PathId;
        const std::unordered_set<TActorId> Subscribers;
    };

    // Cpu load requests
    struct TEvCpuQuotaRequest: public NActors::TEventLocal<TEvCpuQuotaRequest, EvCpuQuotaRequest> {
        explicit TEvCpuQuotaRequest(double maxClusterLoad)
            : MaxClusterLoad(maxClusterLoad)
        {
        }

        const double MaxClusterLoad;
    };

    struct TEvCpuQuotaResponse: public NActors::TEventLocal<TEvCpuQuotaResponse, EvCpuQuotaResponse> {
        explicit TEvCpuQuotaResponse(bool quotaAccepted, double maxClusterLoad, NYql::TIssues issues)
            : QuotaAccepted(quotaAccepted)
            , MaxClusterLoad(maxClusterLoad)
            , Issues(std::move(issues))
        {
        }

        const bool QuotaAccepted;
        const double MaxClusterLoad;
        const NYql::TIssues Issues;
    };

    struct TEvCpuLoadResponse: public NActors::TEventLocal<TEvCpuLoadResponse, EvCpuLoadResponse> {
        TEvCpuLoadResponse(Ydb::StatusIds::StatusCode status, double instantLoad, ui64 cpuNumber, NYql::TIssues issues)
            : Status(status)
            , InstantLoad(instantLoad)
            , CpuNumber(cpuNumber)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const double InstantLoad;
        const ui64 CpuNumber;
        const NYql::TIssues Issues;
    };

    struct TEvNodesInfoRequest: public NActors::TEventLocal<TEvNodesInfoRequest, EvNodesInfoRequest> {};

    struct TEvNodesInfoResponse: public NActors::TEventLocal<TEvNodesInfoResponse, EvNodesInfoResponse> {
        explicit TEvNodesInfoResponse(ui32 nodeCount)
            : NodeCount(nodeCount)
        {
        }

        const ui32 NodeCount;
    };

    // Tables queries events
    struct TEvTablesCreationFinished: public NActors::TEventLocal<TEvTablesCreationFinished, EvTablesCreationFinished> {
        TEvTablesCreationFinished(bool success, NYql::TIssues issues)
            : Success(success)
            , Issues(std::move(issues))
        {
        }

        const bool Success;
        const NYql::TIssues Issues;
    };

    struct TEvCleanupTableResponse: public NActors::TEventLocal<TEvCleanupTableResponse, EvCleanupTableResponse> {
        TEvCleanupTableResponse(Ydb::StatusIds::StatusCode status, const TString& path, NYql::TIssues issues)
            : Status(status)
            , Path(path)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const TString Path;
        const NYql::TIssues Issues;
    };

    struct TEvCleanupTablesFinished: public NActors::TEventLocal<TEvCleanupTablesFinished, EvCleanupTablesFinished> {
        TEvCleanupTablesFinished(bool success, bool tablesReady, NYql::TIssues issues)
            : Success(success)
            , TablesReady(tablesReady)
            , Issues(std::move(issues))
        {
        }

        const bool Success;
        const bool TablesReady;
        const NYql::TIssues Issues;
    };

    struct TEvRefreshPoolStateResponse: public NActors::TEventLocal<TEvRefreshPoolStateResponse, EvRefreshPoolStateResponse> {
        TEvRefreshPoolStateResponse(Ydb::StatusIds::StatusCode status, const TPoolStateDescription& poolState, NYql::TIssues issues)
            : Status(status)
            , PoolState(poolState)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const TPoolStateDescription PoolState;
        const NYql::TIssues Issues;
    };

    struct TEvDelayRequestResponse: public NActors::TEventLocal<TEvDelayRequestResponse, EvDelayRequestResponse> {
        TEvDelayRequestResponse(Ydb::StatusIds::StatusCode status, const TRequestKey& requestKey, NYql::TIssues issues)
            : Status(status)
            , RequestKey(requestKey)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const TRequestKey RequestKey;
        const NYql::TIssues Issues;
    };

    struct TEvStartRequestResponse: public NActors::TEventLocal<TEvStartRequestResponse, EvStartRequestResponse> {
        TEvStartRequestResponse(Ydb::StatusIds::StatusCode status, ui32 nodeId, const TRequestKey& requestKey, NYql::TIssues issues)
            : Status(status)
            , NodeId(nodeId)
            , RequestKey(requestKey)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const ui32 NodeId;
        const TRequestKey RequestKey;
        const NYql::TIssues Issues;
    };

    struct TEvCleanupRequestsResponse: public NActors::TEventLocal<TEvCleanupRequestsResponse, EvCleanupRequestsResponse> {
        TEvCleanupRequestsResponse(Ydb::StatusIds::StatusCode status, const std::vector<TRequestKey>& requestKeys, NYql::TIssues issues)
            : Status(status)
            , RequestKeys(requestKeys)
            , Issues(std::move(issues))
        {
        }

        const Ydb::StatusIds::StatusCode Status;
        const std::vector<TRequestKey> RequestKeys;
        const NYql::TIssues Issues;
    };
};

}   // namespace NKikimr::NWorkloadManager
