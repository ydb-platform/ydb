#include "databases_tracker.h"
#include "resource_pool_registry_actor.h"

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

using NPrivate::EWatchType;

// TResourcePoolRegistryActor is intended to become the single source of truth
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
class TResourcePoolRegistryActor: public TActorBootstrapped<TResourcePoolRegistryActor>, private NPrivate::ITrackerContext {
    struct TWatchKey {
        EWatchType Type;
        TString DatabaseId;
        TString PoolId;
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

    void Handle(TEvTrackDatabase::TPtr& ev) {
        const auto& msg = *ev->Get();
        Databases.TrackDatabase(msg.DatabaseId);
    }

    void Handle(TEvCheckPoolExists::TPtr& ev) {
        const auto& msg = *ev->Get();
        const NPrivate::TPoolCheck check{ msg.PoolId, ev->Sender, ev->Cookie, msg.Deadline };
        if (!msg.DatabaseId || !msg.PoolId || msg.Deadline <= TActivationContext::Monotonic()) {
            return ReplyPoolCheck(check, std::nullopt);
        }
        if (Databases.CheckPoolExists(msg.DatabaseId, check)) {
            Schedule(msg.Deadline, new TEvPrivate::TEvPoolCheckTimeout(msg.DatabaseId));
        }
    }

    void Handle(TEvPrivate::TEvPoolCheckTimeout::TPtr& ev) {
        Databases.ExpireChecks(ev->Get()->DatabaseId, TActivationContext::Monotonic());
    }

    void ReplyPoolCheck(const NPrivate::TPoolCheck& check, std::optional<bool> exists) override {
        auto status = EPoolStatus::Unavailable;
        if (exists && TActivationContext::Monotonic() < check.Deadline) {
            status = *exists ? EPoolStatus::Ready : EPoolStatus::NonExists;
        }
        Send(check.ReplyTo, new TEvCheckPoolExistsResponse(status), 0, check.Cookie);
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
            return Databases.OnDatabaseUpdate(databaseId, std::nullopt);
        }

        const NSchemeCache::TDomainInfo domain(desc.GetDomainDescription());
        const auto schemeShardId = domain.ExtractSchemeShard();
        if (!domain.DomainKey || !schemeShardId) {
            return;
        }
        Databases.OnDatabaseUpdate(
            databaseId, NPrivate::TDatabasesTracker::TDatabaseInfo{
                            .DatabaseId = CreateDatabaseId(DatabaseIdToDatabase(databaseId), domain.IsServerless(), domain.DomainKey),
                            .DomainKey = domain.DomainKey,
                            .SchemeShardId = schemeShardId,
                        });
    }

    TActorId WatchDatabase(const TString& databaseId) override {
        auto watcher = Register(CreateSchemeBoardSubscriber(SelfId(), DatabaseIdToDatabase(databaseId)));
        Watchers.emplace(watcher, TWatchKey{ EWatchType::Database, databaseId, {} });
        return watcher;
    }

    static TString PoolsPath(const TString& databaseId) {
        return TStringBuilder() << DatabaseIdToDatabase(databaseId) << "/.metadata/workload_manager/pools";
    }

    TActorId WatchPoolsDirectory(const TString& databaseId, ui64 schemeShardId) override {
        auto watcher = Register(CreateSchemeBoardSubscriber(SelfId(), PoolsPath(databaseId), schemeShardId));
        Watchers.emplace(watcher, TWatchKey{ EWatchType::PoolsDirectory, databaseId, {} });
        return watcher;
    }

    TActorId WatchPool(const TString& databaseId, const TString& poolId, ui64 schemeShardId) override {
        const TString path = TStringBuilder() << PoolsPath(databaseId) << "/" << poolId;
        auto subscriber = Register(CreateSchemeBoardSubscriber(SelfId(), path, schemeShardId));
        Watchers.emplace(subscriber, TWatchKey{ EWatchType::Pool, databaseId, poolId });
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
            const auto* key = Watchers.FindPtr(pending.Watcher);
            if (!key) {
                return true;
            }
            const auto& [type, databaseId, poolId] = *key;
            Y_DEBUG_ABORT_UNLESS(type == EWatchType::Pool);
            const auto* config = Databases.GetPoolsTracker(databaseId).GetRegistrationConfig(poolId, pending.PathId);
            if (!config) {
                return true;
            }
            // KQP may register the scheduler after the registry starts.
            return Send(scheduler, new NKqp::NScheduler::TEvAddPool(databaseId, poolId, *config));
        });

        if (PendingPools.empty()) {
            RetryDelay = InitialRetryDelay;
        } else {
            Schedule(RetryDelay, new TEvents::TEvWakeup());
            RetryDelay = Min(RetryDelay * 2, TDuration::Seconds(5));
        }
    }

    void UpdatePoolsDirectory(const TString& databaseId, TPathId pathId, const NKikimrScheme::TEvDescribeSchemeResult& result) {
        const auto& desc = result.GetPathDescription();
        if (!pathId || !desc.GetSelf().GetCreateFinished() || desc.GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeDir) {
            return;
        }

        NPrivate::TPoolsDirectoryTracker::TListing listing;
        for (const auto& child : desc.GetChildren()) {
            if (child.GetPathType() == NKikimrSchemeOp::EPathTypeResourcePool && child.GetCreateFinished()) {
                listing.emplace(child.GetName(), TPathId(child.GetSchemeshardId(), child.GetPathId()));
            }
        }
        const auto domainKey = TPathId::FromDomainKey(desc.GetDomainDescription().GetDomainKey());
        Databases.GetPoolsDirectoryTracker(databaseId).OnUpdate(domainKey, pathId, std::move(listing));
    }

    void UpdateDatabasePool(
        const TString& databaseId, const TString& poolId, TPathId pathId, const NKikimrScheme::TEvDescribeSchemeResult& result)
    {
        const auto& desc = result.GetPathDescription();
        if (!pathId || !desc.GetSelf().GetCreateFinished() || !desc.HasResourcePoolDescription()) {
            return;
        }

        NResourcePool::TPoolSettings config;
        ParsePoolSettings(desc.GetResourcePoolDescription(), config);
        const auto domainKey = TPathId::FromDomainKey(desc.GetDomainDescription().GetDomainKey());
        Databases.GetPoolsTracker(databaseId).OnPoolUpdate(poolId, domainKey, pathId, config);
    }

    void Handle(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.DescribeSchemeResult;
        const auto* key = Watchers.FindPtr(ev->Sender);
        if (!key || !result.HasStatus() || result.GetStatus() != NKikimrScheme::StatusSuccess) {
            return;
        }

        const auto& [type, databaseId, poolId] = *key;
        const auto pathId = msg.PathId ? msg.PathId : NSchemeBoard::GetPathId(result);
        switch (type) {
            case EWatchType::Database:
                return UpdateDatabase(databaseId, result);
            case EWatchType::PoolsDirectory:
                return UpdatePoolsDirectory(databaseId, pathId, result);
            case EWatchType::Pool:
                return UpdateDatabasePool(databaseId, poolId, pathId, result);
        }
        Y_ABORT("Unsupported watch type: %u", static_cast<unsigned>(type));
    }

    void Handle(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
        const auto* key = Watchers.FindPtr(ev->Sender);
        if (!key || !ev->Get()->Strong) {
            return;
        }

        // StopWatcher erases the entry that owns these keys.
        const auto [type, databaseId, poolId] = *key;
        const auto pathId = ev->Get()->PathId;
        switch (type) {
            case EWatchType::Database:
                return Databases.OnDatabaseDelete(databaseId, pathId);
            case EWatchType::PoolsDirectory:
                return Databases.GetPoolsDirectoryTracker(databaseId).OnDelete(pathId);
            case EWatchType::Pool:
                return Databases.GetPoolsTracker(databaseId).OnPoolDelete(poolId, pathId);
        }
        Y_ABORT("Unsupported watch type: %u", static_cast<unsigned>(type));
    }

    void PassAway() override {
        Databases.Clear();
        TActorBootstrapped::PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvPrivate::TEvResourcePoolsEnabled, Handle);
        hFunc(TEvTrackDatabase, Handle);
        hFunc(TEvCheckPoolExists, Handle);
        hFunc(TEvPrivate::TEvPoolCheckTimeout, Handle);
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

IActor* CreateResourcePoolRegistryActor() {
    return new TResourcePoolRegistryActor;
}

}   // namespace NKikimr::NWorkloadManager
