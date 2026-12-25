#pragma once

#include <ydb/services/workload_manager/common/events.h>

namespace NKikimr::NWorkloadManager {

// Creates all needed tables for workload service
NActors::IActor* CreateTablesCreator();

// Removes all queries for local node from tables
NActors::IActor* CreateCleanupTablesActor();

// Updates pool lease and returns pool description
NActors::IActor* CreateRefreshPoolStateActor(const NActors::TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters);

// Push / Start / Finish requests in pool
NActors::IActor* CreateDelayRequestActor(const NActors::TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    const TRequestKey& requestKey, TInstant startTime, std::optional<TInstant> waitDeadline, TDuration leaseDuration,
    NMonitoring::TDynamicCounterPtr counters, ui64 cookie);
NActors::IActor* CreateStartRequestActor(const NActors::TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    const std::optional<TRequestKey>& requestKey, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie);
NActors::IActor* CreateCleanupRequestsActor(const NActors::TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    const std::vector<TRequestKey>& requestKeys, NMonitoring::TDynamicCounterPtr counters);

}   // namespace NKikimr::NWorkloadManager
