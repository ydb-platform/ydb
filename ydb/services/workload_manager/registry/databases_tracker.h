#pragma once

#include "pools_tracker.h"

#include <util/generic/hash_set.h>

namespace NKikimr::NWorkloadManager::NPrivate {

// Watches database lifecycles and manages pool tracking for each database.
// Retains explicitly tracked pool names while resource pools are disabled.
class TDatabasesTracker {
public:
    explicit TDatabasesTracker(ITrackerContext& ctx);

    struct TPoolEnableSettings {
        bool Enabled = true;
        bool EnabledOnServerless = false;

        bool IsEnabled(const TString& databaseId) const;
        bool operator==(const TPoolEnableSettings&) const = default;
    };

    void UpdateSettings(TPoolEnableSettings settings);
    void TrackPool(const TString& databaseId, const TString& poolId);
    void Subscribe(const TString& databaseId, const TString& poolId, TActorId subscriber);
    void OnDatabaseUpdate(const TString& databaseId, TPathId domainKey, ui64 schemeShardId);
    void OnDatabaseDelete(const TString& databaseId, TPathId pathId);

    TPoolsTracker& GetPools(const TString& databaseId);
    void RemoveIfEmpty(const TString& databaseId);
    void Clear();

private:
    struct TDatabase {
        TDatabase(ITrackerContext& ctx, const TString& databaseId)
            : Watcher(ctx.WatchDatabase(databaseId))
            , Pools(ctx, databaseId)
        {
        }

        void RestoreTrackedPools() {
            for (const auto& poolId : TrackedPools) {
                Pools.Track(poolId);
            }
        }

        TActorId Watcher;
        THashSet<TString> TrackedPools;
        TPoolsTracker Pools;
        bool Deleted = false;
    };

    TDatabase& GetOrCreate(const TString& databaseId);

    ITrackerContext& Ctx;
    TPoolEnableSettings Settings;
    THashMap<TString, TDatabase> Databases;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
