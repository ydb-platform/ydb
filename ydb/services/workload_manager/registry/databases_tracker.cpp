#include "databases_tracker.h"

#include <ydb/services/workload_manager/common/helpers.h>

namespace NKikimr::NWorkloadManager::NPrivate {

TDatabasesTracker::TDatabasesTracker(ITrackerContext& ctx)
    : Ctx(ctx)
{
}

TDatabasesTracker::TDatabase& TDatabasesTracker::GetOrCreate(const TString& databaseId) {
    return Databases.try_emplace(databaseId, Ctx, databaseId).first->second;
}

bool TDatabasesTracker::TPoolEnableSettings::IsEnabled(const TString& databaseId) const {
    return Enabled && (EnabledOnServerless || !IsServerlessDatabaseId(databaseId));
}

void TDatabasesTracker::UpdateSettings(TPoolEnableSettings settings) {
    if (Settings == settings) {
        return;
    }
    // RemoveIfEmpty may erase the current database, so advance before processing it.
    for (auto it = Databases.begin(); it != Databases.end();) {
        auto& [databaseId, db] = *it++;
        const bool active = settings.IsEnabled(databaseId);
        if (active == Settings.IsEnabled(databaseId)) {
            continue;
        }
        if (!active) {
            db.Pools.ClearPools();
            RemoveIfEmpty(databaseId);
        } else if (!db.Deleted) {
            db.RestoreTrackedPools();
        }
    }
    Settings = settings;
}

void TDatabasesTracker::TrackPool(const TString& databaseId, const TString& poolId) {
    auto& db = GetOrCreate(databaseId);
    if (db.TrackedPools.insert(poolId).second && Settings.IsEnabled(databaseId) && !db.Deleted) {
        db.Pools.Track(poolId);
    }
}

void TDatabasesTracker::Subscribe(const TString& databaseId, const TString& poolId, TActorId subscriber) {
    if (!Settings.IsEnabled(databaseId)) {
        Ctx.NotifyPoolSettingsChanged(databaseId, poolId, subscriber, std::nullopt);
        return;
    }
    auto& db = GetOrCreate(databaseId);
    if (db.Deleted) {
        // The scheduler confirms removal by subscribing a second time.
        Ctx.NotifyPoolSettingsChanged(databaseId, poolId, subscriber, std::nullopt);
        return;
    }
    db.Pools.Subscribe(poolId, subscriber);
}

void TDatabasesTracker::OnDatabaseUpdate(const TString& databaseId, TPathId domainKey, ui64 schemeShardId) {
    auto& db = Databases.at(databaseId);
    const auto previous = db.Pools.GetDomainKey();
    // SchemeBoard may skip the deletion between two generations of the same name.
    if (!db.Deleted && previous && previous != domainKey) {
        OnDatabaseDelete(databaseId, {});
        if (!Databases.contains(databaseId)) {
            return;
        }
    }
    db.Pools.StartWatching(domainKey, schemeShardId);
    if (db.Deleted && Settings.IsEnabled(databaseId)) {
        db.RestoreTrackedPools();
    }
    db.Deleted = false;
}

void TDatabasesTracker::OnDatabaseDelete(const TString& databaseId, TPathId pathId) {
    auto& db = Databases.at(databaseId);
    const auto key = db.Pools.GetDomainKey();
    if (pathId && key && pathId.OwnerId == key.OwnerId && pathId.LocalPathId < key.LocalPathId) {
        return;
    }
    db.Deleted = true;
    db.Pools.ClearPools();
    if (IsServerlessDatabaseId(databaseId)) {
        db.TrackedPools.clear();
    }
    RemoveIfEmpty(databaseId);
}

TPoolsTracker& TDatabasesTracker::GetPools(const TString& databaseId) {
    return Databases.at(databaseId).Pools;
}

void TDatabasesTracker::RemoveIfEmpty(const TString& databaseId) {
    auto it = Databases.find(databaseId);
    if (it->second.Pools.Empty() && it->second.TrackedPools.empty()) {
        Ctx.StopWatcher(it->second.Watcher);
        Databases.erase(it);
    }
}

void TDatabasesTracker::Clear() {
    for (auto& [_, db] : Databases) {
        Ctx.StopWatcher(db.Watcher);
        db.Pools.ClearPools();
    }
    Databases.clear();
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
