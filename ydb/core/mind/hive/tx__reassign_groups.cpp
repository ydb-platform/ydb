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

    TSideEffects SideEffects;

public:
    TTxReassignGroups(TTabletId tabletId,
                      const TActorId& sender,
                      const std::bitset<MAX_TABLET_CHANNELS>& channelProfileNewGroup,
                      bool async,
                      THive *hive)
        : TBase(hive)
        , TabletId(tabletId)
        , Sender(sender)
        , ChannelProfileNewGroup(channelProfileNewGroup)
        , Async(async)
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
                auto row = db.Table<Schema::Tablet>().Key(tablet->Id);
                row.Update<Schema::Tablet::ReassignReason>(tablet->ChannelProfileReassignReason);
                // Async jobs that subscribed to restart notifications finish when the channels are marked.
                if (!Async || Find(tablet->ActorsToNotifyOnRestart, Sender) == tablet->ActorsToNotifyOnRestart.end()) {
                    tablet->ActorsToNotify.push_back(Sender);
                    row.Update<Schema::Tablet::ActorsToNotify>(tablet->ActorsToNotify);
                }

                const ui32 channels = tablet->GetChannelCount();
                for (ui32 channelId = 0; channelId < channels; ++channelId) {
                    if (ChannelProfileNewGroup.none() || ChannelProfileNewGroup.test(channelId)) {
                        tablet->ChannelProfileNewGroup.set(channelId);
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
                if (!tablet->CanParticipateInReassign()
                        && Find(tablet->ActorsToNotifyOnRestart, Sender) != tablet->ActorsToNotifyOnRestart.end())
                {
                    SideEffects.Send(Sender, new TEvPrivate::TEvRestartCancelled(tablet->GetFullTabletId()));
                }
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
                                          bool async) {
    return new TTxReassignGroups(tabletId, actorToNotify, channelProfileNewGroup, async, this);
}

} // NHive
} // NKikimr
