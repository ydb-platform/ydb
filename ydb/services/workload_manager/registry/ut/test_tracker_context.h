#pragma once

#include <ydb/services/workload_manager/registry/tracker_context.h>

#include <util/generic/vector.h>

namespace NKikimr::NWorkloadManager::NPrivate {

struct TTestTrackerContext final: ITrackerContext {
    struct TWatch {
        EWatchType Type;
        TActorId Id;
        TString DatabaseId;
        TString PoolId;
        ui64 SchemeShardId;
    };

    struct TNotification {
        TString DatabaseId;
        TString PoolId;
        TActorId Subscriber;
        std::optional<NResourcePool::TPoolSettings> Config;
    };

    struct TRegistration {
        TActorId Watcher;
        TPathId PathId;
    };

    struct TCheckResult {
        TPoolCheck Check;
        std::optional<bool> Exists;
    };

    TVector<TCheckResult> CheckResults;
    TVector<TWatch> Watches;
    TVector<TActorId> Stopped;
    TVector<TNotification> Notifications;
    TVector<TRegistration> Registrations;

    TActorId WatchDatabase(const TString& databaseId) override {
        return Watch(EWatchType::Database, databaseId, {}, 0);
    }

    TActorId WatchPoolsDirectory(const TString& databaseId, ui64 schemeShardId) override {
        return Watch(EWatchType::PoolsDirectory, databaseId, {}, schemeShardId);
    }

    TActorId WatchPool(const TString& databaseId, const TString& poolId, ui64 schemeShardId) override {
        return Watch(EWatchType::Pool, databaseId, poolId, schemeShardId);
    }

    TActorId Watch(EWatchType type, const TString& databaseId, const TString& poolId, ui64 schemeShardId) {
        const TActorId id(1, 0, Watches.size() + 1, 0);
        Watches.push_back({ type, id, databaseId, poolId, schemeShardId });
        return id;
    }

    void StopWatcher(TActorId watcher) override {
        Stopped.push_back(watcher);
    }

    void NotifyPoolSettingsChanged(const TString& databaseId, const TString& poolId, TActorId subscriber,
        const std::optional<NResourcePool::TPoolSettings>& config) override {
        Notifications.push_back({ databaseId, poolId, subscriber, config });
    }

    void ReplyPoolCheck(const TPoolCheck& check, std::optional<bool> exists) override {
        CheckResults.push_back({ check, exists });
    }

    void RegisterPool(TActorId watcher, TPathId pathId) override {
        Registrations.push_back({ watcher, pathId });
    }
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
