#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxReassignGroups : public TTransactionBase<THive> {
protected:
    TTabletId TabletId;
    TActorId Sender;
    std::bitset<MAX_TABLET_CHANNELS> ChannelProfileNewGroup;
    bool Async;
    NKikimrHive::TEvReassignTablet::EHiveReassignReason Reason;

    TSideEffects SideEffects;

public:
    TTxReassignGroups(TTabletId tabletId,
                      const TActorId& sender,
                      const std::bitset<MAX_TABLET_CHANNELS>& channelProfileNewGroup,
                      bool async,
                      NKikimrHive::TEvReassignTablet::EHiveReassignReason reason,
                      THive *hive)
        : TBase(hive)
        , TabletId(tabletId)
        , Sender(sender)
        , ChannelProfileNewGroup(channelProfileNewGroup)
        , Async(async)
        , Reason(reason)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_REASSIGN_GROUPS; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            YDB_LOG_DEBUG("THive::TTxReassignGroups::Execute reassigning tablet groups",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", tablet->Id},
                {"channelProfileNewGroup", ChannelProfileNewGroup});
            if (tablet->IsReadyToReassignTablet()) {
                NIceDb::TNiceDb db(txc.DB);
                if (!std::exchange(tablet->IsMarkedForReassign, true)) {
                    Self->UpdateCounterTabletsReassigning(+1);
                }
                tablet->ChannelProfileReassignReason = Reason;
                tablet->ChannelProfileNewGroup |= ChannelProfileNewGroup;
                tablet->ActorsToNotify.push_back(Sender);
                db.Table<Schema::Tablet>().Key(tablet->Id).Update(
                            NIceDb::TUpdate<Schema::Tablet::ActorsToNotify>(tablet->ActorsToNotify),
                            NIceDb::TUpdate<Schema::Tablet::ReassignReason>(tablet->ChannelProfileReassignReason));

                const ui32 channels = tablet->GetChannelCount();
                for (ui32 channelId = 0; channelId < channels; ++channelId) {
                    if (ChannelProfileNewGroup.none() || ChannelProfileNewGroup.test(channelId)) {
                        db.Table<Schema::TabletChannel>().Key(TabletId, channelId).Update(NIceDb::TUpdate<Schema::TabletChannel::NeedNewGroup>(true));
                    }
                }
                if (Async) {
                    tablet->NotifyOnRestart("marked for reassign", SideEffects);
                } else {
                    tablet->State = ETabletState::GroupAssignment;
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::State>(ETabletState::GroupAssignment);
                    tablet->InitiateAssignTabletGroups();
                }
            } else {
                YDB_LOG_WARN("THive::TTxReassignGroups::Execute tablet not ready for group reassignment",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", tablet->Id});
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxReassignGroups::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId});
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateReassignGroups(TTabletId tabletId,
                                          const TActorId& actorToNotify,
                                          const std::bitset<MAX_TABLET_CHANNELS>& channelProfileNewGroup,
                                          bool async,
                                          NKikimrHive::TEvReassignTablet::EHiveReassignReason reason) {
    return new TTxReassignGroups(tabletId, actorToNotify, channelProfileNewGroup, async, reason, this);
}

} // NHive
} // NKikimr
