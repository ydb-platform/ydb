#include "databases_tracker.h"

#include <ydb/services/workload_manager/common/helpers.h>

namespace NKikimr::NWorkloadManager::NPrivate {

TDatabasesTracker::TDatabasesTracker(ITrackerContext& ctx)
    : Ctx(ctx)
{
}

bool TDatabasesTracker::TPoolEnableSettings::IsEnabled(const TString& databaseId) const {
    return Enabled && (EnabledOnServerless || !IsServerlessDatabaseId(databaseId));
}

void TDatabasesTracker::UpdateSettings(TPoolEnableSettings settings) {
    if (Settings == settings) {
        return;
    }
    for (auto& [databaseId, db] : Databases) {
        const bool active = settings.IsEnabled(databaseId);
        if (active == Settings.IsEnabled(databaseId)) {
            continue;
        }
        if (!active) {
            db.Directory.Clear();
        } else {
            db.Directory.WatchDirectory();
        }
    }
    Settings = settings;
}

TPoolsDirectoryTracker& TDatabasesTracker::TrackDatabase(const TString& databaseId) {
    return Databases.try_emplace(databaseId, Ctx, databaseId).first->second.Directory;
}

bool TDatabasesTracker::CheckPoolExists(const TString& databaseId, const TPoolCheck& check) {
    if (!Settings.IsEnabled(databaseId)) {
        Ctx.ReplyPoolCheck(check, std::nullopt);
        return false;
    }
    return TrackDatabase(databaseId).CheckPoolExists(check);
}

void TDatabasesTracker::ExpireChecks(const TString& databaseId, TMonotonic now) {
    if (auto* db = Databases.FindPtr(databaseId)) {
        db->Directory.ExpireChecks(now);
    }
}

void TDatabasesTracker::Subscribe(const TString& databaseId, const TString& poolId, TActorId subscriber) {
    if (!Settings.IsEnabled(databaseId)) {
        Ctx.NotifyPoolSettingsChanged(databaseId, poolId, subscriber, std::nullopt);
        return;
    }
    TrackDatabase(databaseId).GetPoolsTracker().Subscribe(poolId, subscriber);
}

void TDatabasesTracker::OnDatabaseUpdate(const TString& databaseId, std::optional<TDatabaseInfo> info) {
    auto& db = Databases.at(databaseId);
    const auto previous = db.Directory.GetPoolsTracker().GetDomainKey();
    // SchemeBoard may skip the deletion between two generations of the same name.
    if (!info || info->DatabaseId != databaseId || (previous && previous != info->DomainKey)) {
        OnDatabaseDelete(databaseId, {});
        return;
    }
    db.Directory.StartWatching(info->DomainKey, info->SchemeShardId, Settings.IsEnabled(databaseId));
}

void TDatabasesTracker::OnDatabaseDelete(const TString& databaseId, TPathId pathId) {
    auto& db = Databases.at(databaseId);
    const auto key = db.Directory.GetPoolsTracker().GetDomainKey();
    if (pathId && key && pathId.OwnerId == key.OwnerId && pathId.LocalPathId < key.LocalPathId) {
        return;
    }
    db.Directory.Clear();
    Ctx.StopWatcher(db.Watcher);
    Databases.erase(databaseId);
}

TPoolsDirectoryTracker& TDatabasesTracker::GetPoolsDirectoryTracker(const TString& databaseId) {
    return Databases.at(databaseId).Directory;
}

void TDatabasesTracker::Clear() {
    for (auto& [_, db] : Databases) {
        Ctx.StopWatcher(db.Watcher);
        db.Directory.Clear();
    }
    Databases.clear();
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
