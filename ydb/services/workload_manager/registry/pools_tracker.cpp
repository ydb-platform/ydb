#include "pools_tracker.h"

namespace NKikimr::NWorkloadManager::NPrivate {

TPoolsTracker::TPoolsTracker(ITrackerContext& ctx, const TString& databaseId)
    : Ctx(ctx)
    , DatabaseId(databaseId)
{
}

TPoolsTracker::TPool& TPoolsTracker::GetOrCreate(const TString& poolId) {
    auto [it, added] = Pools.try_emplace(poolId);
    if (added && SchemeShardId) {
        it->second.Watcher = Ctx.WatchPool(DatabaseId, poolId, SchemeShardId);
    }
    return it->second;
}

void TPoolsTracker::Track(const TString& poolId, TPathId pathId) {
    auto& pool = GetOrCreate(poolId);
    if (pool.ListedPathId != pathId) {
        pool.ListedPathId = pathId;
        if (pool.Config && pool.PathId == pathId) {
            Ctx.RegisterPool(pool.Watcher, pathId);
        }
    }
}

void TPoolsTracker::Untrack(const TString& poolId) {
    auto& pool = Pools.at(poolId);
    pool.ListedPathId = {};
    // Directory and pool notifications can arrive in either order.
    // Keep subscribers until the pool watcher confirms deletion.
    if (pool.Deleted) {
        StopWatcher(pool);
        Pools.erase(poolId);
    }
}

void TPoolsTracker::Subscribe(const TString& poolId, TActorId subscriber) {
    auto& pool = GetOrCreate(poolId);
    if (!pool.Deleted) {
        pool.Subscribers.insert(subscriber);
    }
    if (pool.Config || pool.Deleted) {
        Ctx.NotifyPoolSettingsChanged(DatabaseId, poolId, subscriber, pool.Config);
    }
}

void TPoolsTracker::StartWatching(TPathId domainKey, ui64 schemeShardId) {
    if (DomainKey == domainKey && SchemeShardId == schemeShardId) {
        return;
    }
    DomainKey = domainKey;
    SchemeShardId = schemeShardId;
    for (auto& [poolId, pool] : Pools) {
        StopWatcher(pool);
        pool.Watcher = Ctx.WatchPool(DatabaseId, poolId, schemeShardId);
    }
}

void TPoolsTracker::ClearPools() {
    // The database watch stays active while WLM is disabled.
    for (auto& [poolId, pool] : Pools) {
        StopWatcher(pool);
        NotifyPoolSettingsChanged(poolId, pool);
    }
    Pools.clear();
}

void TPoolsTracker::OnPoolUpdate(const TString& poolId, TPathId domainKey, TPathId pathId, const NResourcePool::TPoolSettings& config) {
    if (domainKey != DomainKey) {
        return;
    }
    auto& pool = Pools.at(poolId);
    pool.Config = config;
    pool.Deleted = false;
    if (pool.PathId != pathId) {
        pool.PathId = pathId;
        if (pool.ListedPathId == pathId) {
            Ctx.RegisterPool(pool.Watcher, pathId);
        }
    }
    NotifyPoolSettingsChanged(poolId, pool);
}

void TPoolsTracker::OnPoolDelete(const TString& poolId, TPathId pathId) {
    auto& pool = Pools.at(poolId);
    if (pathId && pool.PathId) {
        if (pathId.OwnerId != pool.PathId.OwnerId) {
            // Local path ids are only comparable within the same SchemeShard.
            StopWatcher(pool);
            pool.Watcher = Ctx.WatchPool(DatabaseId, poolId, SchemeShardId);
            return;
        }
        // A name subscription may miss an entire pool generation during a disconnect.
        if (pathId.LocalPathId < pool.PathId.LocalPathId) {
            return;
        }
    }
    pool.Config.reset();
    NotifyPoolSettingsChanged(poolId, pool);
    if (pool.ListedPathId) {
        // The scheduler subscribes again after the next TEvAddPool.
        pool.Subscribers.clear();
        pool.Deleted = true;
        pool.PathId = {};
    } else {
        StopWatcher(pool);
        Pools.erase(poolId);
    }
}

const NResourcePool::TPoolSettings* TPoolsTracker::GetRegistrationConfig(const TString& poolId, TPathId pathId) const {
    const auto& pool = Pools.at(poolId);
    return pool.ListedPathId == pathId && pool.Config && pool.PathId == pathId ? &*pool.Config : nullptr;
}

void TPoolsTracker::StopWatcher(TPool& pool) {
    if (pool.Watcher) {
        Ctx.StopWatcher(pool.Watcher);
    }
    pool.Clear();
}

void TPoolsTracker::NotifyPoolSettingsChanged(const TString& poolId, const TPool& pool) {
    for (const auto& subscriber : pool.Subscribers) {
        Ctx.NotifyPoolSettingsChanged(DatabaseId, poolId, subscriber, pool.Config);
    }
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
