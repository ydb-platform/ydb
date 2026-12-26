#include "keyvalue_flat_impl.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/random/random.h>

namespace NKikimr::NKeyValue {

namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

class TKeyValueFlat::TSpaceWatcher : public TActorBootstrapped<TSpaceWatcher> {
    TKeyValueFlat& Tablet;
    const TPathId Tenant;
    TPathId WatchedPath;
    ui64 LookupCookie = 0;
    std::optional<THashMap<TString, TString>> StoragePoolKindsByName;
    THashMap<ui32, TString> HistoricalGroupPools;
    TString LastStorageStats;
    ui64 StorageStatsRound = 0;

    void Watch(TPathId path) {
        if (WatchedPath == path) {
            return;
        }

        if (WatchedPath) {
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        }

        StoragePoolKindsByName.reset();
        WatchedPath = path;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(path));
    }

    void Handle(TEvSchemeShard::TEvFindTabletSubDomainPathIdResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (ev->Cookie != LookupCookie || result.GetTabletId() != Tablet.TabletID()) {
            return;
        }

        ++LookupCookie;
        if (result.GetStatus() == NKikimrScheme::TEvFindTabletSubDomainPathIdResult::SUCCESS) {
            Watch(TPathId(result.GetSchemeShardId(), result.GetSubDomainPathId()));
        } else if (!WatchedPath || WatchedPath.OwnerId != Tenant.OwnerId) {
            // An external tenant is reached through its parent. Keep a known local owner on a lookup miss.
            Watch(Tenant);
        }

        // The first lookup can race tablet registration. Recheck even if statistics
        // reporting is disabled, so a lost adoption notification cannot leave a stale owner.
        constexpr auto interval = TDuration::Minutes(5);
        const auto jitter = TDuration::MicroSeconds(RandomNumber(interval.MicroSeconds()));
        Schedule(interval + jitter, new TEvents::TEvWakeup(LookupCookie));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == LookupCookie) {
            FindDomain();
        }
    }

    void Handle(TEvNodeWardenGroupInfo::TPtr& ev);

    STRICT_STFUNC(StateWork,
        hFunc(TEvSchemeShard::TEvFindTabletSubDomainPathIdResult, Handle)
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, HandleUpdate)
        hFunc(TEvNodeWardenGroupInfo, Handle)
        hFunc(TEvents::TEvWakeup, Handle)
        cFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::EventType, FindDomain)
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable)
    )

public:
    explicit TSpaceWatcher(TKeyValueFlat& tablet)
        : Tablet(tablet)
        , Tenant(tablet.Info()->TenantPathId)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        FindDomain();
    }

    void PassAway() override {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        TActorBootstrapped::PassAway();
    }

    void FindDomain() {
        // Hive keeps the original tenant when another volume adopts this tablet.
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvFindTabletSubDomainPathId(Tablet.TabletID()), Tenant.OwnerId, false),
            0, ++LookupCookie);
        Schedule(TDuration::MilliSeconds(PeriodicRefreshMs), new TEvents::TEvWakeup(LookupCookie));
    }

    void HandleUpdate(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev);
    void ReportStorageUsage();

    static void PersistDiskQuota(TKeyValueState& state, NTabletFlatExecutor::TTransactionContext& txc) {
        TVector<TLogoBlobID> trashBeingCommitted;
        TSimpleDbFlat db(txc.DB, trashBeingCommitted);
        state.PersistState(db);
    }

    struct TTxPersistDiskQuota : NTabletFlatExecutor::TTransactionBase<TKeyValueFlat> {
        using TTransactionBase::TTransactionBase;

        TTxType GetTxType() const override { return TXTYPE_PERSIST_DISK_QUOTA; }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TSpaceWatcher::PersistDiskQuota(Self->State, txc);
            return true;
        }

        void Complete(const TActorContext&) override {}
    };
};

void TKeyValueFlat::TSpaceWatcher::HandleUpdate(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
    const auto* msg = ev->Get();
    const auto& description = msg->Result->GetPathDescription();
    if (msg->PathId != WatchedPath || !description.HasDomainDescription()) {
        return;
    }

    const auto& domain = description.GetDomainDescription();
    const ui64 schemeShard = domain.GetProcessingParams().GetSchemeShard();
    if (schemeShard && schemeShard != WatchedPath.OwnerId) {
        // The parent SchemeShard does not own the partitions of an external tenant.
        ++LookupCookie;
        Watch(TPathId(schemeShard, NSchemeShard::RootPathId));
        return;
    }

    const bool exceeded = domain.GetDomainState().GetDiskQuotaExceeded();
    if (Tablet.State.GetDiskQuotaExceeded() != exceeded) {
        Tablet.State.SetDiskQuotaExceeded(exceeded);
        InvokeOtherActor(Tablet, &TKeyValueFlat::PersistDiskQuota);
    }

    THashMap<TString, TString> poolKinds;
    for (const auto& pool : domain.GetStoragePools()) {
        if (!pool.GetName().empty()) {
            poolKinds.emplace(pool.GetName(), pool.GetKind());
        }
    }

    if (!StoragePoolKindsByName || *StoragePoolKindsByName != poolKinds) {
        StoragePoolKindsByName = std::move(poolKinds);
        ReportStorageUsage();
    }
}

void TKeyValueFlat::TSpaceWatcher::Handle(TEvNodeWardenGroupInfo::TPtr& ev) {
    const auto& group = ev->Get()->Record.GetGroup();
    if (group.GetGroupID() == ev->Cookie && !group.GetStoragePoolName().empty()) {
        HistoricalGroupPools[ev->Cookie] = group.GetStoragePoolName();
        if (AllOf(Tablet.State.GetHistoricalGroupUsage(), [&](const auto& usage) {
                return HistoricalGroupPools.contains(usage.first.second);
            })) {
            ReportStorageUsage();
        }
    }
}

void TKeyValueFlat::TSpaceWatcher::ReportStorageUsage() {
    if (!StoragePoolKindsByName || !AppData()->FeatureFlags.GetEnablePeriodicKeyValueStats()) {
        return;
    }

    // Channel history contains group IDs only. Retry missing metadata on the next refresh
    // instead of replacing the last complete report with a partial one.
    THashSet<ui32> missing;
    for (const auto& [key, bytes] : Tablet.State.GetHistoricalGroupUsage()) {
        const ui32 group = key.second;
        if (!HistoricalGroupPools.contains(group) && missing.insert(group).second) {
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvNodeWardenQueryGroupInfo(group), 0, group);
        }
    }

    if (!missing.empty()) {
        return;
    }

    auto report = MakeHolder<TEvKeyValue::TEvPeriodicKeyValueStats>();
    Tablet.State.FillPeriodicKeyValueStats(report->Record, *StoragePoolKindsByName, HistoricalGroupPools);
    // Retransmit the same round until its contents change. SchemeShard can drop duplicates
    // before scheduling a transaction, including after a lost report or a restart.
    auto snapshot = report->Record.storage_pools().SerializeAsString();
    if (!StorageStatsRound || snapshot != LastStorageStats) {
        LastStorageStats = std::move(snapshot);
        ++StorageStatsRound;
    }

    report->Record.set_round(StorageStatsRound);
    Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(report.Release(), WatchedPath.OwnerId, false));
}

void TKeyValueFlat::StartSpaceWatcher() {
    if (Info()->TabletType == TTabletTypes::KeyValue && Info()->TenantPathId) {
        SpaceWatcher = new TSpaceWatcher(*this);
        RegisterWithSameMailbox(SpaceWatcher);
    }
}

void TKeyValueFlat::StopSpaceWatcher() {
    // The watcher borrows the tablet state and must stop before the tablet is destroyed.
    if (SpaceWatcher) {
        InvokeOtherActor(*SpaceWatcher, &TSpaceWatcher::PassAway);
        SpaceWatcher = nullptr;
    }
}

void TKeyValueFlat::PersistDiskQuota() {
    Execute(new TSpaceWatcher::TTxPersistDiskQuota(this));
}

void TKeyValueFlat::ReportStorageUsage() {
    if (SpaceWatcher) {
        InvokeOtherActor(*SpaceWatcher, &TSpaceWatcher::ReportStorageUsage);
    }
}

void TKeyValueFlat::Handle(TEvSchemeShard::TEvFindTabletSubDomainPathIdResult::TPtr& ev) {
    const auto& result = ev->Get()->Record;
    if (SpaceWatcher && result.GetTabletId() == TabletID() &&
            result.GetStatus() == NKikimrScheme::TEvFindTabletSubDomainPathIdResult::SUCCESS) {
        // Re-read the current mapping even if adoption notifications arrived out of order.
        InvokeOtherActor(*SpaceWatcher, &TSpaceWatcher::FindDomain);
    }
}

void TKeyValueFlat::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
    if (SpaceWatcher) {
        InvokeOtherActor(*SpaceWatcher, &TSpaceWatcher::HandleUpdate, ev);
    }
}

} // namespace NKikimr::NKeyValue
