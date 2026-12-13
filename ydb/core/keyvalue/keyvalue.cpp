#include "keyvalue_flat_impl.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr {

namespace NKeyValue {

namespace {

namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

class TSpaceWatcher : public TActorBootstrapped<TSpaceWatcher> {
    const TActorId Tablet;
    const ui64 TabletId;
    const TPathId Tenant;
    TPathId WatchedPath;
    ui64 LookupCookie = 0;

    void FindDomain() {
        // Hive keeps the original tenant when another volume adopts this tablet.
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvFindTabletSubDomainPathId(TabletId), Tenant.OwnerId, false),
            0, ++LookupCookie);
        Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup(LookupCookie));
    }

    void Watch(TPathId path) {
        if (WatchedPath == path) {
            return;
        }

        if (WatchedPath) {
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        }

        WatchedPath = path;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(path));
    }

    void Handle(TEvSchemeShard::TEvFindTabletSubDomainPathIdResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (ev->Cookie != LookupCookie || result.GetTabletId() != TabletId) {
            return;
        }

        ++LookupCookie;
        if (result.GetStatus() == NKikimrScheme::TEvFindTabletSubDomainPathIdResult::SUCCESS) {
            Watch(TPathId(result.GetSchemeShardId(), result.GetSubDomainPathId()));
        } else {
            // The parent SchemeShard does not own the partitions of an external tenant.
            Watch(Tenant);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
        const auto* msg = ev->Get();
        if (msg->PathId != WatchedPath) {
            return;
        }

        const auto& domain = msg->Result->GetPathDescription().GetDomainDescription();
        const ui64 schemeShard = domain.GetProcessingParams().GetSchemeShard();
        if (schemeShard && schemeShard != WatchedPath.OwnerId) {
            Watch(TPathId(schemeShard, NSchemeShard::RootPathId));
            return;
        }

        Send(Tablet, ev->Release().Release());
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Sender == Tablet || ev->Get()->Tag == LookupCookie) {
            FindDomain();
        }
    }

    void PassAway() override {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        TActorBootstrapped::PassAway();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvSchemeShard::TEvFindTabletSubDomainPathIdResult, Handle)
        hFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle)
        hFunc(TEvents::TEvWakeup, Handle)
        cFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::EventType, FindDomain)
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable)
        cFunc(TEvents::TEvPoison::EventType, PassAway)
    )

public:
    TSpaceWatcher(TActorId tablet, ui64 tabletId, TPathId tenant)
        : Tablet(tablet)
        , TabletId(tabletId)
        , Tenant(tenant)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        FindDomain();
    }
};

} // namespace

void TKeyValueFlat::StartSpaceWatcher() {
    if (Info()->TabletType == TTabletTypes::KeyValue && Info()->TenantPathId) {
        SpaceWatcherId = RegisterWithSameMailbox(new TSpaceWatcher(SelfId(), TabletID(), Info()->TenantPathId));
    }
}

void TKeyValueFlat::Handle(NSchemeShard::TEvSchemeShard::TEvFindTabletSubDomainPathIdResult::TPtr& ev) {
    const auto& result = ev->Get()->Record;
    if (SpaceWatcherId && result.GetTabletId() == TabletID() &&
            result.GetStatus() == NKikimrScheme::TEvFindTabletSubDomainPathIdResult::SUCCESS) {
        // Re-read the current mapping even if adoption notifications arrived out of order.
        Send(SpaceWatcherId, new TEvents::TEvWakeup());
    }
}

struct TKeyValueFlat::TTxPersistDiskQuota : NTabletFlatExecutor::ITransaction {
    TKeyValueFlat* const Self;

    explicit TTxPersistDiskQuota(TKeyValueFlat* self)
        : Self(self)
    {}

    TTxType GetTxType() const override { return TXTYPE_PERSIST_DISK_QUOTA; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        TVector<TLogoBlobID> trashBeingCommitted;
        TSimpleDbFlat db(txc.DB, trashBeingCommitted);
        Self->State.PersistState(db);
        return true;
    }

    void Complete(const TActorContext&) override {}
};

void TKeyValueFlat::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
    const auto* msg = ev->Get();
    if (!SpaceWatcherId) {
        return;
    }

    const auto& description = msg->Result->GetPathDescription();
    if (!description.HasDomainDescription()) {
        return;
    }

    const auto& domain = description.GetDomainDescription();
    const bool exceeded = domain.GetDomainState().GetDiskQuotaExceeded();
    if (State.GetDiskQuotaExceeded() != exceeded) {
        State.SetDiskQuotaExceeded(exceeded);
        Execute(new TTxPersistDiskQuota(this), ActorContext());
    }

    THashMap<TString, TString> poolKinds;
    for (const auto& pool : domain.GetStoragePools()) {
        if (!pool.GetName().empty()) {
            poolKinds.emplace(pool.GetName(), pool.GetKind());
        }
    }

    if (QuotaPathId != msg->PathId || StoragePoolKindsByName != poolKinds) {
        QuotaPathId = msg->PathId;
        StoragePoolKindsByName = std::move(poolKinds);
        ReportStorageUsage();
    }
}

void TKeyValueFlat::Handle(TEvNodeWardenGroupInfo::TPtr& ev) {
    const auto& group = ev->Get()->Record.GetGroup();
    if (group.GetGroupID() == ev->Cookie && !group.GetStoragePoolName().empty()) {
        HistoricalGroupPools[ev->Cookie] = group.GetStoragePoolName();
        if (AllOf(State.GetHistoricalGroupUsage(), [&](const auto& usage) {
                return HistoricalGroupPools.contains(usage.first.second);
            })) {
            ReportStorageUsage();
        }
    }
}

void TKeyValueFlat::ReportStorageUsage() {
    if (!QuotaPathId || !AppData()->FeatureFlags.GetEnablePeriodicKeyValueStats()) {
        return;
    }

    // Channel history contains group IDs only. Retry missing metadata on the next refresh
    // instead of replacing the last complete report with a partial one.
    THashSet<ui32> missing;
    for (const auto& [key, bytes] : State.GetHistoricalGroupUsage()) {
        const ui32 group = key.second;
        if (!HistoricalGroupPools.contains(group) && missing.insert(group).second) {
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvNodeWardenQueryGroupInfo(group), 0, group);
        }
    }

    if (!missing.empty()) {
        return;
    }

    auto report = MakeHolder<TEvKeyValue::TEvPeriodicKeyValueStats>();
    State.FillPeriodicKeyValueStats(report->Record, StoragePoolKindsByName, HistoricalGroupPools);
    report->Record.set_sub_domain_path_id(QuotaPathId.LocalPathId);
    // Retransmit the same round until its contents change. SchemeShard can drop duplicates
    // before scheduling a transaction, including after a lost report or a restart.
    auto snapshot = report->Record.storage_pools().SerializeAsString();
    if (!StorageStatsRound || snapshot != LastStorageStats) {
        LastStorageStats = std::move(snapshot);
        ++StorageStatsRound;
    }

    report->Record.set_round(StorageStatsRound);
    Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(report.Release(), QuotaPathId.OwnerId, false));
}

bool TKeyValueFlat::TTxRequest::CheckConsistency(NTabletFlatExecutor::TTransactionContext &txc) {
#ifdef KIKIMR_KEYVALUE_CONSISTENCY_CHECKS
    Y_ABORT_UNLESS(Self->State.GetStateBytes() == Self->State.RecountStateBytes(), "StateBytes# %s Recount# %s",
        Self->State.GetStateBytes().ToString().c_str(), Self->State.RecountStateBytes().ToString().c_str());
    // Load feeds the tablet counters and resource metrics, so the scratch state needs its own
    TKeyValueState state;
    state.SetupTabletCounters(MakeTabletCounters());
    NMetrics::TResourceMetrics scratchMetrics(Self->TabletID(), 0, TActorId());
    state.SetupResourceMetrics(&scratchMetrics);
    if (!TTxInit::LoadStateFromDB(state, txc.DB)) {
        return false;
    }
    Y_ABORT_UNLESS(!state.GetIsDamaged());
    state.VerifyEqualIndex(Self->State);
    txc.DB.NoMoreReadsForTx();
    return true;
#else
    Y_UNUSED(txc);
    return true;
#endif
}

} // NKeyValue

IActor* CreateKeyValueFlat(const TActorId &tablet, TTabletStorageInfo *info) {
    return new NKeyValue::TKeyValueFlat(tablet, info);
}

} // NKikimr
