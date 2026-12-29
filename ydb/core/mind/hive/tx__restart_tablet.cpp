#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxRestartTablet : public TTransactionBase<THive> {
protected:
    TFullTabletId TabletId;
    TNodeId PreferredNodeId;
    TSideEffects SideEffects;
    bool ForceStop = false;
    TBridgePileId DrainSource;
public:
    TTxRestartTablet(TFullTabletId tabletId, THive *hive, bool forceStop = false)
        : TBase(hive)
        , TabletId(tabletId)
        , PreferredNodeId(0)
        , ForceStop(forceStop)
    {}

    TTxRestartTablet(TFullTabletId tabletId, TNodeId preferredNodeId, THive *hive, TBridgePileId drainSource)
        : TBase(hive)
        , TabletId(tabletId)
        , PreferredNodeId(preferredNodeId)
        , DrainSource(drainSource)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_RESTART_TABLET; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        TTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            if (PreferredNodeId == 0) {
                YDB_LOG_DEBUG("THive::TTxRestartTablet::Execute restarting tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletInfo", tablet->ToString()});
            } else {
                YDB_LOG_DEBUG("THive::TTxRestartTablet::Execute restarting tablet on preferred node",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletInfo", tablet->ToString()},
                    {"preferredNodeId", PreferredNodeId});
            }
            if (!tablet->IsStopped()) {
                tablet->CancelPendingStart();
                NIceDb::TNiceDb db(txc.DB);
                if (tablet->Node != nullptr) {
                    if (tablet->IsLeader()) {
                        auto& leader = tablet->AsLeader();
                        db.Table<Schema::Tablet>().Key(leader.Id).Update<Schema::Tablet::LeaderNode>(0);
                        if (DrainSource && tablet->Node->BridgePileId == DrainSource) {
                            leader.DrainSourcePile = DrainSource;
                            Self->GetPile(DrainSource).MovingLeaders.insert(leader.Id);
                            db.Table<Schema::Tablet>().Key(leader.Id).Update<Schema::Tablet::DrainSourcePile>(DrainSource.GetLocalDb());
                        }
                    } else {
                        db.Table<Schema::TabletFollowerTablet>().Key(tablet->GetFullTabletId()).Update<Schema::TabletFollowerTablet::FollowerNode>(0);
                    }
                }
                tablet->InitiateStop(SideEffects, !ForceStop);
            }
            if (tablet->IsLeader() && tablet->AsLeader().ChannelProfileNewGroup.any()) {
                tablet->AsLeader().InitiateAssignTabletGroups();
            } else {
                tablet->InitiateBoot(PreferredNodeId);
                if (tablet->IsLeader()) {
                    tablet->AsLeader().InitiateFollowersBoot();
                }
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxRestartTablet::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"sideEffects", SideEffects});
        SideEffects.Complete(ctx);
    }
};

ITransaction* THive::CreateRestartTablet(TFullTabletId tabletId) {
    return new TTxRestartTablet(tabletId, this);
}

ITransaction* THive::CreateRestartTablet(TFullTabletId tabletId, TNodeId preferredNodeId, TBridgePileId drainSource) {
    return new TTxRestartTablet(tabletId, preferredNodeId, this, drainSource);
}

ITransaction* THive::CreateForceRestartTablet(TFullTabletId tabletId) {
    return new TTxRestartTablet(tabletId, this, true);
}

} // NHive
} // NKikimr
