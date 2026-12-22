#include "actors.h"
#include "resource_pool_registry.h"

#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/helpers.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/services/workload_manager/common/helpers.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NWorkloadManager {
namespace {

// TResourcePoolRegistry is intended to become the single source of truth
// for resource pool configurations within WLM.
//
// Currently, it tracks resource pool changes via SchemeBoard and
// notifies the CPU scheduler. Pool subscriptions in the WLM service
// are intentionally retained during the transition.
//
// TODO:
// - Maintain an up-to-date snapshot of resource pools.
// - Expose the snapshot to other WLM components.
// - Replace pool subscriptions in the WLM service with the registry.
// - Handle WLM enable/disable transitions.
// - Discover resource pools automatically via SchemeBoard.
class TResourcePoolRegistry: public TActorBootstrapped<TResourcePoolRegistry> {
    struct TPool {
        TActorId Watcher;
        TPathId PathId;
        std::optional<NResourcePool::TPoolSettings> Config;
        THashSet<TActorId> Subscribers;
        bool Tracked = false;
        bool Deleted = false;
    };

    struct TDatabase {
        ui64 WatchKey = 0;
        ui64 SchemeShardId = 0;
        THashMap<TString, TPool> Pools;
    };

    struct TPoolKey {
        TString DatabaseId;
        TString PoolId;
    };

public:
    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    TPool& WatchPool(const TString& databaseId, const TString& poolId) {
        auto [db, inserted] = Databases.try_emplace(databaseId);
        auto& state = db->second;
        if (inserted) {
            SubscribeDatabase(databaseId, state);
        }
        auto [pool, added] = state.Pools.try_emplace(poolId);
        if (added && state.SchemeShardId) {
            pool->second.Watcher = Subscribe(databaseId, poolId, state.SchemeShardId);
        }
        return pool->second;
    }

    void Handle(TEvTrackPool::TPtr& ev) {
        const auto& msg = *ev->Get();
        auto& pool = WatchPool(msg.DatabaseId, msg.PoolId);
        pool.Tracked = true;
    }

    void Handle(TEvSubscribeOnPoolChanges::TPtr& ev) {
        const auto& msg = *ev->Get();
        auto& pool = WatchPool(msg.DatabaseId, msg.PoolId);
        if (!pool.Deleted) {
            pool.Subscribers.insert(ev->Sender);
        }
        if (pool.Config || pool.Deleted) {
            Send(ev->Sender, new TEvUpdatePoolInfo(msg.DatabaseId, msg.PoolId, pool.Config, std::nullopt));
        }
    }

    void Notify(const TString& databaseId, const TString& poolId, const TPool& pool) {
        for (const auto& subscriber : pool.Subscribers) {
            Send(subscriber, new TEvUpdatePoolInfo(databaseId, poolId, pool.Config, std::nullopt));
        }
    }

    void SubscribeDatabase(const TString& databaseId, TDatabase& state) {
        state.WatchKey = ++NextKey;
        DatabaseByKey.emplace(state.WatchKey, databaseId);
        Resolve(databaseId);
    }

    // Copy the id before removing the watcher that owns it.
    void ResubscribeDatabase(TString databaseId, TDatabase& state) {
        UnsubscribeDatabase(state);
        SubscribeDatabase(databaseId, state);
    }

    void Resolve(const TString& databaseId) {
        auto fetcher = Register(CreateDatabaseFetcherActor(SelfId(), DatabaseIdToDatabase(databaseId)));
        Fetchers.emplace(fetcher, databaseId);
    }

    void Handle(TEvFetchDatabaseResponse::TPtr& ev) {
        auto fetcher = Fetchers.find(ev->Sender);
        if (fetcher == Fetchers.end()) {
            return;
        }
        const TString databaseId = fetcher->second;
        Fetchers.erase(fetcher);
        auto& state = Databases.at(databaseId);
        const auto& msg = *ev->Get();
        if (msg.Status == Ydb::StatusIds::NOT_FOUND) {
            // Confirm removal on re-subscription after the database was dropped.
            for (auto it = state.Pools.begin(); it != state.Pools.end();) {
                auto& pool = it->second;
                Notify(databaseId, it->first, pool);
                if (pool.Tracked) {
                    pool.Subscribers.clear();
                    ++it;
                } else {
                    state.Pools.erase(it++);
                }
            }
            if (state.Pools.empty()) {
                DatabaseByKey.erase(state.WatchKey);
                Databases.erase(databaseId);
                return;
            }
        }
        if (msg.Status != Ydb::StatusIds::SUCCESS || !msg.SchemeShardId || !msg.PathId) {
            Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup(state.WatchKey));
            return;
        }
        if (msg.DatabaseId != databaseId) {
            StopWatching(databaseId, state);
            Databases.erase(databaseId);
            return;
        }
        state.SchemeShardId = msg.SchemeShardId;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(msg.PathId, state.WatchKey));
        for (auto& [poolId, pool] : state.Pools) {
            pool.Watcher = Subscribe(databaseId, poolId, state.SchemeShardId);
        }
    }

    TActorId Subscribe(const TString& databaseId, const TString& poolId, ui64 schemeShardId) {
        const TString path = TStringBuilder() << DatabaseIdToDatabase(databaseId) << "/.metadata/workload_manager/pools/" << poolId;
        auto subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), path, schemeShardId));
        Watchers.emplace(subscriber, TPoolKey{ databaseId, poolId });
        return subscriber;
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        auto it = DatabaseByKey.find(ev->Get()->Tag);
        if (it != DatabaseByKey.end()) {
            Resolve(it->second);
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        auto it = Watchers.find(ev->Sender);
        if (it == Watchers.end()) {
            return;
        }
        const auto& msg = *ev->Get();
        const auto& result = msg.DescribeSchemeResult;
        const auto pathId = msg.PathId ? msg.PathId : NSchemeBoard::GetPathId(result);
        if (!pathId || result.GetStatus() != NKikimrScheme::StatusSuccess || !result.GetPathDescription().HasResourcePoolDescription()) {
            return;
        }
        const auto& [databaseId, poolId] = it->second;
        auto& pool = Databases.at(databaseId).Pools.at(poolId);
        ParsePoolSettings(result.GetPathDescription().GetResourcePoolDescription(), pool.Config.emplace());
        if (pool.Tracked && pool.PathId != pathId) {
            Send(NKqp::MakeKqpSchedulerServiceId(SelfId().NodeId()), new NKqp::NScheduler::TEvAddPool(databaseId, poolId, *pool.Config));
        }
        pool.PathId = pathId;
        pool.Deleted = false;
        Notify(databaseId, poolId, pool);
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        auto it = Watchers.find(ev->Sender);
        if (it == Watchers.end() || !ev->Get()->Strong) {
            return;
        }
        const auto& [databaseId, poolId] = it->second;
        auto& state = Databases.at(databaseId);
        auto& pool = state.Pools.at(poolId);
        const auto& pathId = ev->Get()->PathId;
        if (pathId && pool.PathId) {
            if (pathId.OwnerId != pool.PathId.OwnerId) {
                // Local path ids are only comparable within the same SchemeShard.
                ResubscribeDatabase(databaseId, state);
                return;
            }
            // A name subscription may miss an entire pool generation during a disconnect.
            if (pathId.LocalPathId < pool.PathId.LocalPathId) {
                return;
            }
        }
        pool.Config.reset();
        Notify(databaseId, poolId, pool);
        if (pool.Tracked) {
            // The scheduler subscribes again after the next TEvAddPool.
            pool.Subscribers.clear();
            pool.Deleted = true;
            pool.PathId = {};
        } else {
            Send(pool.Watcher, new TEvents::TEvPoison);
            state.Pools.erase(poolId);
            if (state.Pools.empty()) {
                UnsubscribeDatabase(state);
                Databases.erase(databaseId);
            }
            Watchers.erase(it);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev) {
        auto it = DatabaseByKey.find(ev->Get()->Key);
        if (it == DatabaseByKey.end()) {
            return;
        }
        const TString databaseId = it->second;
        StopWatching(databaseId, Databases.at(databaseId));
        Databases.erase(databaseId);
    }

    void UnsubscribeDatabase(TDatabase& state) {
        DatabaseByKey.erase(state.WatchKey);
        if (state.SchemeShardId) {
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(state.WatchKey));
            state.SchemeShardId = 0;
        }
        for (auto& [poolId, pool] : state.Pools) {
            if (pool.Watcher) {
                Watchers.erase(pool.Watcher);
                Send(pool.Watcher, new TEvents::TEvPoison);
                pool.Watcher = {};
            }
            pool.PathId = {};
            pool.Config.reset();
            pool.Deleted = false;
        }
    }

    void StopWatching(const TString& databaseId, TDatabase& state) {
        UnsubscribeDatabase(state);
        for (const auto& [poolId, pool] : state.Pools) {
            Notify(databaseId, poolId, pool);
        }
    }

    void PassAway() override {
        for (auto& [databaseId, state] : Databases) {
            StopWatching(databaseId, state);
        }
        TActorBootstrapped::PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvTrackPool, Handle);
        hFunc(TEvSubscribeOnPoolChanges, Handle);
        hFunc(TEvFetchDatabaseResponse, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
        hFunc(TSchemeBoardEvents::TEvNotifyUpdate, Handle);
        hFunc(TSchemeBoardEvents::TEvNotifyDelete, Handle);
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted, Handle);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable);
        sFunc(TEvents::TEvPoison, PassAway);
    )

    ui64 NextKey = 0;
    THashMap<TString, TDatabase> Databases;
    THashMap<ui64, TString> DatabaseByKey;
    THashMap<TActorId, TString> Fetchers;
    THashMap<TActorId, TPoolKey> Watchers;
};

}   // namespace

IActor* CreateResourcePoolRegistry() {
    return new TResourcePoolRegistry;
}

}   // namespace NKikimr::NWorkloadManager
