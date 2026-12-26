#pragma once

#include <ydb/services/workload_manager/registry/tracker_context.h>

#include <util/generic/vector.h>

namespace NKikimr::NWorkloadManager::NPrivate {

struct TTestTrackerContext final: ITrackerContext {
    struct TWatch {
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

    TVector<TWatch> Watches;
    TVector<TActorId> Stopped;
    TVector<TNotification> Notifications;
    TVector<TRegistration> Registrations;

    TActorId WatchDatabase(const TString& databaseId) override {
        return WatchPool(databaseId, {}, 0);
    }

    TActorId WatchPool(const TString& databaseId, const TString& poolId, ui64 schemeShardId) override {
        const TActorId id(1, 0, Watches.size() + 1, 0);
        Watches.push_back({ id, databaseId, poolId, schemeShardId });
        return id;
    }

    void StopWatcher(TActorId watcher) override {
        Stopped.push_back(watcher);
    }

    void NotifyPoolSettingsChanged(const TString& databaseId, const TString& poolId, TActorId subscriber,
        const std::optional<NResourcePool::TPoolSettings>& config) override {
        Notifications.push_back({ databaseId, poolId, subscriber, config });
    }

    void RegisterPool(TActorId watcher, TPathId pathId) override {
        Registrations.push_back({ watcher, pathId });
    }
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
