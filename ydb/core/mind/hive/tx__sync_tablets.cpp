#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxSyncTablets : public TTransactionBase<THive> {
    TActorId Local;
    NKikimrLocal::TEvSyncTablets SyncTablets;
    TSideEffects SideEffects;
    bool DrainPending = false;

public:
    TTxSyncTablets(const TActorId &local, NKikimrLocal::TEvSyncTablets& rec, THive* hive)
        : TBase(hive)
        , Local(local)
    {
        SyncTablets.Swap(&rec);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_SYNC_TABLETS; }

    bool IsSameTablet(const TTabletInfo* local, const NKikimrLocal::TEvSyncTablets_TTabletInfo& remote) const {
        if (local->IsFollower()) {
            if (remote.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_FOLLOWER) {
                if (local->AsFollower().Id == remote.GetFollowerId()
                        && (local->IsStopped() || local->IsPresentOnLocal(Local))) {
                    return true;
                }
            }
        } else {
            if (remote.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_LEADER) {
                if (remote.GetGeneration() >= local->GetLeader().KnownGeneration) {
                    return true;
                }
            }
        }
        return false;
    }

    bool IsMovedOutByPileDrain(const TNodeInfo& node, const TTabletInfo& tablet) const {
        if (!Self->BridgeInfo || tablet.GetNodeFilter().IsAllowedPile(node.BridgePileId)) {
            return false;
        }
        const auto* pile = Self->FindPile(node.BridgePileId);
        if (!pile || !NBridge::PileStateTraits(pile->State).AllowsConnection) {
            return false; // the pile is disconnected, its tablets are restarted elsewhere anyway
        }
        return node.MatchesFilter(tablet.GetNodeFilter(), nullptr, /* checkPile */ false);
    }

    void MarkPileForDrain(NIceDb::TNiceDb& db, TBridgePileId pileId) {
        DrainPending = true;
        auto& pile = Self->GetPile(pileId);
        if (pile.Drain) {
            return;
        }
        YDB_LOG_NOTICE("THive::TTxSyncTablets::Execute pile has tablets its placement does not allow, draining",
            {"logPrefix", GetLogPrefix()},
            {"pileId", pileId});
        pile.Drain = true;
        db.Table<Schema::BridgePile>().Key(pile.GetId()).Update<Schema::BridgePile::Drain>(true);
    }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxSyncTablets::Execute synchronizing tablets with node",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", Local.NodeId()});
        SideEffects.Reset(Self->SelfId());
        DrainPending = false;
        NIceDb::TNiceDb db(txc.DB);
        TNodeInfo& node = Self->GetNode(Local.NodeId());
        THashSet<std::pair<TTabletId, TFollowerId>> tabletsToRestart;
        THashSet<std::pair<TTabletId, TFollowerId>> tabletsToBoot;
        const bool isLockedTabletsSendMetrics = Self->CurrentConfig.GetLockedTabletsSendMetrics();
        for (const auto& t : node.Tablets) {
            for (TTabletInfo* tablet : t.second) {
                if (!(isLockedTabletsSendMetrics && tablet->IsLeader() && tablet->AsLeader().IsLockedToActor())) {
                    tabletsToRestart.insert(tablet->GetFullTabletId());
                }
            }
        }
        auto foundTablet = [&](TTabletInfo* tablet, const TString& state) {
            auto tabletId = tablet->GetFullTabletId();
            if (node.MatchesFilter(tablet->NodeFilter)) {
                YDB_LOG_TRACE("THive::TTxSyncTablets::Execute confirmed tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Local.NodeId()},
                    {"state", state},
                    {"tabletId", tabletId});
                tabletsToRestart.erase(tabletId);
            } else if (IsMovedOutByPileDrain(node, *tablet)) {
                // the tablet is only in a pile it is not allowed in anymore (e.g. after a switchover):
                // keep it running, the pile drain moves it out gradually instead of restarting everything at once
                YDB_LOG_TRACE("THive::TTxSyncTablets::Execute confirmed tablet left for the pile drain",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Local.NodeId()},
                    {"pileId", node.BridgePileId},
                    {"state", state},
                    {"tabletId", tabletId});
                tabletsToRestart.erase(tabletId);
                MarkPileForDrain(db, node.BridgePileId);
            } else {
                YDB_LOG_TRACE("THive::TTxSyncTablets::Execute confirmed tablet not allowed on this node",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Local.NodeId()},
                    {"state", state},
                    {"tabletId", tabletId});
            }
            if (tablet->GetLeader().IsBootingSuppressed()) {
                tablet->InitiateStop(SideEffects, EHiveEventReason::BootingSuppressed);
                // persist zeroed NodeId so it survives a hive restart
                if (tablet->IsLeader()) {
                    db.Table<Schema::Tablet>().Key(tablet->GetLeader().Id)
                        .Update<Schema::Tablet::LeaderNode>(0);
                    tablet->AsLeader().RestoreLockedTabletMetrics();
                } else {
                    db.Table<Schema::TabletFollowerTablet>().Key(tabletId)
                        .Update<Schema::TabletFollowerTablet::FollowerNode>(0);
                }
            }
        };
        // Local may still report an old instance after the tablet has been locked.
        // Stop that instance at the reporting Local without changing the lock or
        // the external owner's metrics accounting.
        const auto isLockedLeaderReport = [](const TTabletInfo& tablet, const auto& reported) {
            return tablet.IsLeader() && tablet.AsLeader().IsLockedToActor()
                && reported.GetBootMode() == NKikimrLocal::BOOT_MODE_LEADER;
        };
        const auto stopReportedTablet = [&](const TTabletInfo& tablet, const auto& reported) {
            ui32 generation = reported.GetGeneration();
            if (isLockedLeaderReport(tablet, reported)) {
                generation = Max(generation, tablet.AsLeader().KnownGeneration);
            }
            const auto tabletId = tablet.GetFullTabletId();
            SideEffects.Send(Local, new TEvLocal::TEvStopTablet(tabletId, generation));
            tabletsToRestart.erase(tabletId);
        };
        const auto rejectUnexpectedTablet = [&](const TTabletInfo& tablet, const NKikimrLocal::TEvSyncTablets_TTabletInfo& reported) {
            if (!Self->BridgeInfo || tablet.IsPresentOnLocal(Local) || tablet.GetNodeFilter().IsAllowedPile(node.BridgePileId)) {
                return false;
            }
            const auto tabletId = tablet.GetFullTabletId();
            stopReportedTablet(tablet, reported);
            if (tablet.IsStopped()) {
                tabletsToBoot.insert(tabletId);
            }
            return true;
        };
        for (const NKikimrLocal::TEvSyncTablets_TTabletInfo& ti : SyncTablets.GetInbootTablets()) {
            auto tabletId = std::pair<TTabletId, TFollowerId>(ti.GetTabletId(), ti.GetFollowerId());
            TTabletInfo* tablet = Self->FindTablet(tabletId);
            if (tablet) {
                if (!tablet->GetLeader().IsReadyToWork()) {
                    stopReportedTablet(*tablet, ti);
                    continue;
                }
                if (rejectUnexpectedTablet(*tablet, ti)) {
                    continue;
                }
                if (IsSameTablet(tablet, ti)) {
                    if (tablet->IsLeader()) {
                        tablet->GetLeader().KnownGeneration = ti.GetGeneration();
                    }
                    tablet->BecomeStarting(node.Id, EHiveEventReason::SyncTablets);
                    foundTablet(tablet, "starting");
                    continue;
                }
                if (isLockedLeaderReport(*tablet, ti)) {
                    tablet->SendStopTablet(Local, SideEffects);
                }
            } else {
                SideEffects.Send(Local, new TEvLocal::TEvStopTablet(tabletId));
                YDB_LOG_TRACE("THive::TTxSyncTablets::Execute rejected unknown starting tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Local.NodeId()},
                    {"tabletId", tabletId});
                tabletsToRestart.erase(tabletId);
            }
        }
        for (const NKikimrLocal::TEvSyncTablets_TTabletInfo& ti : SyncTablets.GetOnlineTablets()) {
            auto tabletId = std::pair<TTabletId, TFollowerId>(ti.GetTabletId(), ti.GetFollowerId());
            TTabletInfo* tablet = Self->FindTablet(tabletId);
            if (tablet) {
                const auto state = tablet->GetLeader().State;
                if (state == ETabletState::Stopped || state == ETabletState::Stopping || state == ETabletState::StoppingInGroupAssignment) {
                    stopReportedTablet(*tablet, ti);
                    continue;
                }
                if (rejectUnexpectedTablet(*tablet, ti)) {
                    continue;
                }
                if (IsSameTablet(tablet, ti)) {
                    if (tablet->IsLeader()) {
                        tablet->GetLeader().KnownGeneration = ti.GetGeneration();
                    }
                    // Capture the placement before BecomeRunning records the online leader.
                    const bool confirmsBoot = tablet->NodeId == 0;
                    if (tablet->BecomeRunning(node.Id, EHiveEventReason::SyncTablets)) {
                        if (tablet->IsLeader()) {
                            db.Table<Schema::Tablet>().Key(tablet->GetLeader().Id).Update(NIceDb::TUpdate<Schema::Tablet::LeaderNode>(tablet->NodeId),
                                                                                          NIceDb::TUpdate<Schema::Tablet::KnownGeneration>(tablet->GetLeader().KnownGeneration));
                            tabletsToBoot.insert(tabletId);
                        } else {
                            db.Table<Schema::TabletFollowerTablet>().Key(tablet->GetFullTabletId()).Update(
                                        NIceDb::TUpdate<Schema::TabletFollowerTablet::GroupID>(tablet->AsFollower().FollowerGroup.Id),
                                        NIceDb::TUpdate<Schema::TabletFollowerTablet::FollowerNode>(tablet->NodeId));
                        }
                    }
                    foundTablet(tablet, "running");
                    if (tablet->IsLeader() && tablet->IsRunning()) {
                        Self->FinishMigrationWaitForRise(tabletId.first, db, SideEffects);
                        if (confirmsBoot && tablet->AsLeader().ChannelProfileNewGroup.none()) {
                            tablet->AsLeader().NotifyTabletCreated(txc, SideEffects);
                        }
                    }
                    continue;
                }
                if (ti.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_FOLLOWER) {
                    SideEffects.Send(Local, new TEvLocal::TEvStopTablet(tabletId)); // the tablet is running somewhere else
                    YDB_LOG_TRACE("THive::TTxSyncTablets::Execute stopped running tablet on wrong node",
                        {"logPrefix", GetLogPrefix()},
                        {"nodeId", Local.NodeId()},
                        {"tabletId", tabletId});
                    tabletsToBoot.insert(tabletId);
                    tabletsToRestart.erase(tabletId);
                    continue;
                }
                if (isLockedLeaderReport(*tablet, ti)) {
                    tablet->SendStopTablet(Local, SideEffects);
                }
            } else {
                SideEffects.Send(Local, new TEvLocal::TEvStopTablet(tabletId));
                YDB_LOG_TRACE("THive::TTxSyncTablets::Execute rejected unknown running tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Local.NodeId()},
                    {"tabletId", tabletId});
                tabletsToRestart.erase(tabletId);
            }
        }
        for (std::pair<TTabletId, TFollowerId> tabletId : tabletsToRestart) {
            Self->Execute(Self->CreateRestartTablet(tabletId), ctx);
        }
        for (std::pair<TTabletId, TFollowerId> tabletId : tabletsToBoot) {
            TTabletInfo* tablet = Self->FindTablet(tabletId.first, tabletId.second);
            if (tablet != nullptr) {
                tablet->GetLeader().TryToBoot(); // for followers
            }
        }
        Self->ProcessBootQueue();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxSyncTablets::Complete",
            {"logPrefix", GetLogPrefix()},
            {"nodeId", Local.NodeId()});
        SideEffects.Complete(ctx, Self->Requests);
        if (DrainPending) {
            Self->ProcessPileDrains();
        }
    }
};

ITransaction* THive::CreateSyncTablets(const TActorId &local, NKikimrLocal::TEvSyncTablets& rec) {
    return new TTxSyncTablets(local, rec, this);
}

} // NHive
} // NKikimr
