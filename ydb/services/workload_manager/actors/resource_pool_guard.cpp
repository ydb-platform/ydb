#include "resource_pool_guard.h"
#include "actors.h"

#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/helpers.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/services/workload_manager/common/helpers.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

namespace NKikimr::NWorkloadManager {
namespace {

class TResourcePoolGuard : public TActorBootstrapped<TResourcePoolGuard> {
    struct TDatabase {
        ui64 WatchKey = 0;
        ui64 SchemeShardId = 0;
        THashMap<TString, TActorId> Subscribers;
    };

    struct TPool {
        TString DatabaseId;
        TString PoolId;
        TPathId PathId;
    };

public:
    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    void Handle(TEvTrackPool::TPtr& ev) {
        const auto& msg = *ev->Get();
        auto [db, inserted] = Databases.try_emplace(msg.DatabaseId);
        auto& state = db->second;
        if (inserted) {
            state.WatchKey = ++NextKey;
            DatabaseByKey.emplace(state.WatchKey, msg.DatabaseId);
            Resolve(msg.DatabaseId);
        }
        auto [pool, added] = state.Subscribers.try_emplace(msg.PoolId);
        if (added && state.SchemeShardId) {
            pool->second = Subscribe(msg.DatabaseId, msg.PoolId, state.SchemeShardId);
        }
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
        if (msg.Status != Ydb::StatusIds::SUCCESS || !msg.SchemeShardId || !msg.PathId) {
            Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup(state.WatchKey));
            return;
        }
        if (msg.DatabaseId != databaseId) {
            DatabaseByKey.erase(state.WatchKey);
            Databases.erase(databaseId);
            return;
        }
        state.SchemeShardId = msg.SchemeShardId;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(msg.PathId, state.WatchKey));
        for (auto& [poolId, subscriber] : state.Subscribers) {
            subscriber = Subscribe(databaseId, poolId, state.SchemeShardId);
        }
    }

    TActorId Subscribe(const TString& databaseId, const TString& poolId, ui64 schemeShardId) {
        const TString path = TStringBuilder() << DatabaseIdToDatabase(databaseId)
            << "/.metadata/workload_manager/pools/" << poolId;
        auto subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), path, schemeShardId));
        Pools.emplace(subscriber, TPool{databaseId, poolId, {}});
        return subscriber;
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        auto it = DatabaseByKey.find(ev->Get()->Tag);
        if (it != DatabaseByKey.end()) {
            Resolve(it->second);
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        auto it = Pools.find(ev->Sender);
        const auto& msg = *ev->Get();
        const auto pathId = msg.PathId ? msg.PathId : NSchemeBoard::GetPathId(msg.DescribeSchemeResult);
        if (it == Pools.end() || !pathId || it->second.PathId == pathId) {
            return;
        }
        auto& pool = it->second;
        pool.PathId = pathId;
        Send(NKqp::MakeKqpSchedulerServiceId(SelfId().NodeId()),
            new NKqp::NScheduler::TEvAddPool(pool.DatabaseId, pool.PoolId, /*stopRemoving=*/true));
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        auto it = Pools.find(ev->Sender);
        if (it != Pools.end() && ev->Get()->Strong) {
            it->second.PathId = {};
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev) {
        auto it = DatabaseByKey.find(ev->Get()->Key);
        if (it == DatabaseByKey.end()) {
            return;
        }
        auto& state = Databases.at(it->second);
        StopWatching(state);
        Databases.erase(it->second);
        DatabaseByKey.erase(it);
    }

    void StopWatching(const TDatabase& state) {
        if (state.SchemeShardId) {
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(state.WatchKey));
        }
        for (const auto& [_, subscriber] : state.Subscribers) {
            if (subscriber) {
                Pools.erase(subscriber);
                Send(subscriber, new TEvents::TEvPoison);
            }
        }
    }

    void PassAway() override {
        for (const auto& [_, state] : Databases) {
            StopWatching(state);
        }
        TActorBootstrapped::PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvTrackPool, Handle);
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
    THashMap<TActorId, TPool> Pools;
};

} // namespace

TActorId MakeResourcePoolGuardId(ui32 nodeId) {
    return TActorId(nodeId, "wlm_guard");
}

IActor* CreateResourcePoolGuard() {
    return new TResourcePoolGuard;
}

} // namespace NKikimr::NWorkloadManager
