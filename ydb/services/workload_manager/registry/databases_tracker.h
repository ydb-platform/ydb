#pragma once

#include "pools_tracker.h"

#include <util/generic/hash_set.h>

namespace NKikimr::NWorkloadManager::NPrivate {

// Watches database lifecycles and manages pool tracking for each database.
// Retains explicitly tracked pool names while resource pools are disabled.
class TDatabasesTracker {
public:
    explicit TDatabasesTracker(ITrackerContext& ctx);

    void SetEnabled(bool enabled, bool enabledOnServerless);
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

    bool IsEnabled(const TString& databaseId) const;
    TDatabase& GetOrCreate(const TString& databaseId);

    ITrackerContext& Ctx;
    bool Enabled = true;
    bool EnabledOnServerless = false;
    THashMap<TString, TDatabase> Databases;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
