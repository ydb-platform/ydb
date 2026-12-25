#include "databases_tracker.h"
#include "resource_pool_registry.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/protos/workload_manager_config.pb.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/helpers.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/services/workload_manager/common/events.h>
#include <ydb/services/workload_manager/common/helpers.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/vector.h>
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
// - Discover resource pools automatically via SchemeBoard.
class TResourcePoolRegistry: public TActorBootstrapped<TResourcePoolRegistry>, private NPrivate::ITrackerContext {
    struct TWatchKey {
        TString DatabaseId;
        std::optional<TString> PoolId;
    };

    struct TPendingPool {
        TActorId Watcher;
        TPathId PathId;
    };

    static constexpr TDuration InitialRetryDelay = TDuration::MilliSeconds(100);

public:
    void Bootstrap() {
        const auto& flags = AppData()->FeatureFlags;
        const bool wlmEnabled = AppData()->WorkloadManagerConfig.GetEnabled();
        Databases.UpdateSettings({
            .Enabled = flags.GetEnableResourcePools() || wlmEnabled,
            .EnabledOnServerless = flags.GetEnableResourcePoolsOnServerless() || wlmEnabled,
        });
        Become(&TThis::StateWork);
    }

private:
    void Handle(TEvPrivate::TEvResourcePoolsEnabled::TPtr& ev) {
        Databases.UpdateSettings({ ev->Get()->Enabled, ev->Get()->EnabledOnServerless });
    }

    void Handle(TEvTrackPool::TPtr& ev) {
        const auto& msg = *ev->Get();
        Databases.TrackPool(msg.DatabaseId, msg.PoolId);
    }

    void Handle(TEvSubscribeOnPoolChanges::TPtr& ev) {
        const auto& msg = *ev->Get();
        Databases.Subscribe(msg.DatabaseId, msg.PoolId, ev->Sender);
    }

    void UpdateDatabase(TString databaseId, const NKikimrScheme::TEvDescribeSchemeResult& result) {
        const auto& desc = result.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (!self.GetCreateFinished() || !desc.HasDomainDescription()) {
            return;
        }
        const auto type = self.GetPathType();
        if (type != NKikimrSchemeOp::EPathTypeSubDomain && type != NKikimrSchemeOp::EPathTypeExtSubDomain &&
            !(type == NKikimrSchemeOp::EPathTypeDir && self.GetPathId() == NSchemeShard::RootPathId)) {
            Databases.OnDatabaseDelete(databaseId, {});
            return;
        }

        const NSchemeCache::TDomainInfo domain(desc.GetDomainDescription());
        const auto schemeShardId = domain.ExtractSchemeShard();
        if (!domain.DomainKey || !schemeShardId) {
            return;
        }
        if (CreateDatabaseId(DatabaseIdToDatabase(databaseId), domain.IsServerless(), domain.DomainKey) != databaseId) {
            Databases.OnDatabaseDelete(databaseId, {});
            return;
        }
        Databases.OnDatabaseUpdate(databaseId, domain.DomainKey, schemeShardId);
    }

    TActorId WatchDatabase(const TString& databaseId) override {
        auto watcher = Register(CreateSchemeBoardSubscriber(SelfId(), DatabaseIdToDatabase(databaseId)));
        Watchers.emplace(watcher, TWatchKey{ databaseId, std::nullopt });
        return watcher;
    }

    TActorId WatchPool(const TString& databaseId, const TString& poolId, ui64 schemeShardId) override {
        const TString path = TStringBuilder() << DatabaseIdToDatabase(databaseId) << "/.metadata/workload_manager/pools/" << poolId;
        auto subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), path, schemeShardId));
        Watchers.emplace(subscriber, TWatchKey{ databaseId, poolId });
        return subscriber;
    }

    void StopWatcher(TActorId watcher) override {
        Watchers.erase(watcher);
        Send(watcher, new TEvents::TEvPoison);
    }

    void NotifyPoolSettingsChanged(const TString& databaseId, const TString& poolId, TActorId subscriber,
        const std::optional<NResourcePool::TPoolSettings>& config) override {
        Send(subscriber, new TEvUpdatePoolInfo(databaseId, poolId, config, std::nullopt));
    }

    void RegisterPool(TActorId watcher, TPathId pathId) override {
        PendingPools.push_back({ watcher, pathId });
        // A non-empty queue already has a retry scheduled.
        if (PendingPools.size() == 1) {
            RegisterPoolsInScheduler();
        }
    }

    void RegisterPoolsInScheduler() {
        const auto scheduler = NKqp::MakeKqpSchedulerServiceId(SelfId().NodeId());
        EraseIf(PendingPools, [&](const TPendingPool& pending) {
            const auto* key = MapFindPtr(Watchers, pending.Watcher);
            if (!key) {
                return true;
            }
            const auto& [databaseId, poolId] = *key;
            const auto* config = Databases.GetPools(databaseId).GetRegistrationConfig(*poolId, pending.PathId);
            if (!config) {
                return true;
            }
            // KQP may register the scheduler after the registry starts.
            return Send(scheduler, new NKqp::NScheduler::TEvAddPool(databaseId, *poolId, *config));
        });

        if (PendingPools.empty()) {
            RetryDelay = InitialRetryDelay;
        } else {
            Schedule(RetryDelay, new TEvents::TEvWakeup());
            RetryDelay = Min(RetryDelay * 2, TDuration::Seconds(5));
        }
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.DescribeSchemeResult;
        if (!result.HasStatus() || result.GetStatus() != NKikimrScheme::StatusSuccess) {
            return;
        }
        const auto* key = MapFindPtr(Watchers, ev->Sender);
        if (!key) {
            return;
        }
        const auto& [databaseId, poolId] = *key;
        if (!poolId) {
            UpdateDatabase(databaseId, result);
            return;
        }
        const auto pathId = msg.PathId ? msg.PathId : NSchemeBoard::GetPathId(result);
        const auto& desc = result.GetPathDescription();
        if (!pathId || !desc.HasResourcePoolDescription()) {
            return;
        }
        NResourcePool::TPoolSettings config;
        ParsePoolSettings(desc.GetResourcePoolDescription(), config);
        const auto domainKey = TPathId::FromDomainKey(desc.GetDomainDescription().GetDomainKey());
        Databases.GetPools(databaseId).OnPoolUpdate(*poolId, domainKey, pathId, config);
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        const auto* key = MapFindPtr(Watchers, ev->Sender);
        if (!key || !ev->Get()->Strong) {
            return;
        }
        // StopWatcher erases the entry that owns these keys.
        const auto [databaseId, poolId] = *key;
        if (!poolId) {
            Databases.OnDatabaseDelete(databaseId, ev->Get()->PathId);
            return;
        }
        Databases.GetPools(databaseId).OnPoolDelete(*poolId, ev->Get()->PathId);
        Databases.RemoveIfEmpty(databaseId);
    }

    void PassAway() override {
        Databases.Clear();
        TActorBootstrapped::PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvPrivate::TEvResourcePoolsEnabled, Handle);
        hFunc(TEvTrackPool, Handle);
        hFunc(TEvSubscribeOnPoolChanges, Handle);
        sFunc(TEvents::TEvWakeup, RegisterPoolsInScheduler);
        hFunc(TSchemeBoardEvents::TEvNotifyUpdate, Handle);
        hFunc(TSchemeBoardEvents::TEvNotifyDelete, Handle);
        sFunc(TEvents::TEvPoison, PassAway);
    )

    TVector<TPendingPool> PendingPools;
    TDuration RetryDelay = InitialRetryDelay;
    NPrivate::TDatabasesTracker Databases{ *this };
    THashMap<TActorId, TWatchKey> Watchers;
};

}   // namespace

IActor* CreateResourcePoolRegistry() {
    return new TResourcePoolRegistry;
}

}   // namespace NKikimr::NWorkloadManager
