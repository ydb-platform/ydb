#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxReleaseTablets : public TTransactionBase<THive> {
    THolder<TEvHive::TEvReleaseTablets::THandle> Request;
    THolder<TEvHive::TEvReleaseTabletsReply> Response = MakeHolder<TEvHive::TEvReleaseTabletsReply>();
    TVector<std::pair<TTabletId, TActorId>> UnlockedFromActor;
    bool NeedToProcessPendingOperations = false;
    TSideEffects SideEffects;

public:
    TTxReleaseTablets(THolder<TEvHive::TEvReleaseTablets::THandle> event, THive *hive)
        : TBase(hive)
        , Request(std::move(event))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_RELEASE_TABLETS; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const NKikimrHive::TEvReleaseTablets& request(Request->Get()->Record);
        NKikimrHive::TEvReleaseTabletsReply& response(Response->Record);
        SideEffects.Reset(Self->SelfId());
        YDB_LOG_DEBUG("THive::TTxReleaseTablets::Execute releasing tablets from parent hive",
            {"logPrefix", GetLogPrefix()},
            {"request", request});
        NIceDb::TNiceDb db(txc.DB);
        if (request.RejectedTabletIDsSize()) {
            // The child can retry a rejection after we have already started a
            // different transfer. Only undo reservations from the rejected one.
            const std::pair<TTabletId, ui64> rejected(request.GetNewOwnerID(), request.GetRejectedTransferId());
            for (TTabletId id : request.GetRejectedTabletIDs()) {
                const auto reservation = Self->SeizeReservations.find(id);
                if (!request.HasRejectedTransferId() || reservation == Self->SeizeReservations.end() ||
                        reservation->second != rejected) {
                    continue;
                }
                Self->SeizeReservations.erase(reservation);
                Self->Tablets.at(id).SeizedByChild = false;
                db.Table<Schema::Tablet>().Key(id).Update<Schema::Tablet::SeizedByChild>(false);
                NeedToProcessPendingOperations = true;
            }
            response.SetRejectedTransferId(request.GetRejectedTransferId());
            return true;
        }

        // A release retry after commit has no live tablet. Read its final key
        // before any destructive changes, since the read can fault.
        response.Clear();
        for (TTabletId id : request.GetTabletIDs()) {
            auto* owner = response.AddTabletOwners();
            if (const auto* tablet = Self->FindTablet(id)) {
                owner->SetOwner(tablet->Owner.first);
                owner->SetOwnerIdx(tablet->Owner.second);
            } else {
                const TSequencer::TSequence point(UniqPartFromTabletID(id));
                using TOwners = Schema::TabletOwners;
                auto row = db.Table<TOwners>().Key(point.Begin, point.End).Select<TOwners::ReleasedTabletOwner>();
                if (!row.IsReady()) {
                    return false;
                }
                if (!row.EndOfSet() && row.HaveValue<TOwners::ReleasedTabletOwner>()) {
                    const auto key = row.GetValue<TOwners::ReleasedTabletOwner>();
                    owner->SetOwner(key.first);
                    owner->SetOwnerIdx(key.second);
                }
            }
        }
        for (TTabletId tabletId : request.GetTabletIDs()) {
            TLeaderTabletInfo* tablet = Self->FindTablet(tabletId);
            if (tablet != nullptr) {
                Y_ABORT_UNLESS(tablet->SeizedByChild);

                if (tablet->IsAlive() && tablet->Node != nullptr) {
                    tablet->SendStopTablet(tablet->Node->Local, SideEffects);
                    for (TFollowerTabletInfo& follower : tablet->Followers) {
                        if (follower.IsAlive() && follower.Node != nullptr) {
                            follower.SendStopTablet(follower.Node->Local, SideEffects);
                        }
                    }
                }

                db.Table<Schema::Metrics>().Key(tablet->Id, 0).Delete();
                for (const TTabletChannelInfo& channelInfo : tablet->TabletStorageInfo->Channels) {
                    for (const TTabletChannelInfo::THistoryEntry& historyInfo : channelInfo.History) {
                        db.Table<Schema::TabletChannelGen>().Key(tablet->Id, channelInfo.Channel, historyInfo.FromGeneration).Delete();
                    }
                    db.Table<Schema::TabletChannel>().Key(tablet->Id, channelInfo.Channel).Delete();
                }
                for (TFollowerTabletInfo& follower : tablet->Followers) {
                    auto fullTabletId = follower.GetFullTabletId();
                    db.Table<Schema::TabletFollowerTablet>().Key(fullTabletId).Delete();
                    db.Table<Schema::Metrics>().Key(fullTabletId).Delete();
                }
                for (TFollowerGroup& group : tablet->FollowerGroups) {
                    db.Table<Schema::TabletFollowerGroup>().Key(tablet->Id, group.Id).Delete();
                }
                db.Table<Schema::Tablet>().Key(tablet->Id).Delete();
                TActorId unlockedFromActor = tablet->ClearLockedToActor();
                if (unlockedFromActor) {
                    UnlockedFromActor.emplace_back(tabletId, unlockedFromActor);
                }
                if (Self->PendingCreateTablets.count({tablet->Owner.first, tablet->Owner.second}) > 0) {
                    NeedToProcessPendingOperations = true;
                }
                Self->CancelForcedReassigns(*tablet, SideEffects);
                const auto owner = tablet->Owner;
                Self->DeleteTablet(tablet->Id);

                ui64 uniqPart = UniqPartFromTabletID(tabletId);
                ui64 newOwnerId = request.GetNewOwnerID();
                TSequencer::TSequence pointSeq(uniqPart);

                db.Table<Schema::TabletOwners>().Key(pointSeq.Begin, pointSeq.End).Update(
                    NIceDb::TUpdate<Schema::TabletOwners::OwnerId>(newOwnerId),
                    NIceDb::TUpdate<Schema::TabletOwners::ReleasedTabletOwner>(owner));
                Self->Keeper.AddOwnedSequence(newOwnerId, pointSeq);
                Self->ReleasedTabletByOwner[owner] = uniqPart;
            }

            response.AddTabletIDs(tabletId);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxReleaseTablets::Complete",
            {"logPrefix", GetLogPrefix()},
            {"requestRecord", Request->Get()->Record},
            {"sideEffects", SideEffects});
        SideEffects.Complete(ctx, Self->Requests);
        for (const auto& unlockedFromActor : UnlockedFromActor) {
            // Notify lock owner that lock has been lost
            ctx.Send(unlockedFromActor.second, new TEvHive::TEvLockTabletExecutionLost(unlockedFromActor.first, NKikimrHive::LOCK_LOST_REASON_TABLET_RELEASED));
        }
        ctx.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
        if (NeedToProcessPendingOperations) {
            YDB_LOG_DEBUG("THive::TTxReleaseTablets::Complete retrying pending operations",
                {"logPrefix", GetLogPrefix()});
            Self->ProcessPendingOperations();
        }
    }
};

ITransaction* THive::CreateReleaseTablets(TEvHive::TEvReleaseTablets::TPtr event) {
    return new TTxReleaseTablets(THolder(std::move(event.Release())), this);
}

} // NHive
} // NKikimr
