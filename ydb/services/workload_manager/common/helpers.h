#pragma once

#include <ydb/core/base/path.h>
#include <ydb/core/protos/workload_manager_config.pb.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <library/cpp/retry/retry_policy.h>
#include <util/string/builder.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NKikimr::NWorkloadManager {

inline TString ResourcePoolNotFoundMessage(const TString& poolId) {
    return TStringBuilder() << "Resource pool \"" << poolId << "\" does not exist or you do not have permission to describe it.";
}

inline TString ResourcePoolAccessDeniedMessage(const TString& poolId) {
    return TStringBuilder() << "You do not have permission to use resource pool \"" << poolId << "\".";
}

inline TString ResourcePoolDisabledMessage(const TString& poolId, const NResourcePool::TPoolSettings& config) {
    return TStringBuilder() << "Resource pool " << poolId << " was disabled due to zero "
                            << (config.ConcurrentQueryLimit == 0 ? "concurrent query limit" : "total CPU limit");
}

inline TString GetPoolKey(const TString& databaseId, const TString& poolId) {
    return CanonizePath(TStringBuilder() << databaseId << "/" << poolId);
}

template <typename TDerived>
class TSchemeActorBase: public NActors::TActorBootstrapped<TDerived> {
    using TRetryPolicy = IRetryPolicy<bool>;

protected:
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;

public:
    TSchemeActorBase() {
    }

    void Bootstrap() {
        static_cast<TDerived*>(this)->DoBootstrap();
        StartRequest();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->Reason == NActors::TEvents::TEvUndelivered::ReasonActorUnknown && ScheduleRetry("Scheme service not found")) {
            return;
        }

        YDB_LOG_ERROR_COMP(NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] Scheme service is unavailable",
            {"logPrefix", LogPrefix()});
        OnFatalError(Ydb::StatusIds::UNAVAILABLE, NYql::TIssue("Scheme service is unavailable"));
    }

    STRICT_STFUNC(StateFuncBase,
        sFunc(TEvents::TEvWakeup, StartRequest);
        hFunc(TEvents::TEvUndelivered, Handle);
    )

protected:
    virtual void StartRequest() = 0;
    virtual void OnFatalError(Ydb::StatusIds::StatusCode status, NYql::TIssue issue) = 0;

    virtual TString LogPrefix() const = 0;

protected:
    bool ScheduleRetry(NYql::TIssues issues, bool longDelay = false) {
        if (!RetryState) {
            RetryState = CreateRetryState();
        }

        if (const auto delay = RetryState->GetNextRetryDelay(longDelay)) {
            Issues.AddIssues(issues);
            this->Schedule(*delay, new TEvents::TEvWakeup());
            YDB_LOG_WARN_COMP(NKikimrServices::KQP_WORKLOAD_SERVICE, "[WorkloadService] Scheduled retry",
                {"logPrefix", LogPrefix()},
                {"error", issues.ToOneLineString()});
            return true;
        }

        return false;
    }

    bool ScheduleRetry(const TString& message, bool longDelay = false) {
        return ScheduleRetry({ NYql::TIssue(message) }, longDelay);
    }

private:
    static TRetryPolicy::IRetryState::TPtr CreateRetryState() {
        return TRetryPolicy::GetExponentialBackoffPolicy(
            [](bool longDelay) {
                return longDelay ? ERetryErrorClass::LongRetry : ERetryErrorClass::ShortRetry;
            }, TDuration::MilliSeconds(100), TDuration::MilliSeconds(500), TDuration::Seconds(1), std::numeric_limits<size_t>::max(),
            TDuration::Seconds(10))
            ->CreateRetryState();
    }

protected:
    NYql::TIssues Issues;

private:
    TRetryPolicy::IRetryState::TPtr RetryState;
};

TString DatabaseIdToDatabase(TStringBuf databaseId);

bool IsServerlessDatabaseId(TStringBuf databaseId);

NYql::TIssues GroupIssues(const NYql::TIssues& issues, const TString& message);

void ParsePoolSettings(const NKikimrSchemeOp::TResourcePoolDescription& description, NResourcePool::TPoolSettings& poolConfig);

ui64 SaturationSub(ui64 x, ui64 y);

NResourcePool::TPoolSettings PoolSettingsFromConfig(const NKikimrConfig::TWorkloadManagerConfig& workloadManagerConfig);

}   // namespace NKikimr::NWorkloadManager
