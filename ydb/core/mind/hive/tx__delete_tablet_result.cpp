#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxDeleteTabletResult : public TTransactionBase<THive> {
    TEvTabletBase::TEvDeleteTabletResult::TPtr Result;
    TTabletId TabletId;
    TSideEffects SideEffects;
    THashMap<TString, THashSet<TStorageGroupId>> DeletedGroupsByPool;
    bool Success;

public:
    TTxDeleteTabletResult(TEvTabletBase::TEvDeleteTabletResult::TPtr& ev, THive* hive)
        : TBase(hive)
        , Result(ev)
        , TabletId(Result->Get()->TabletId)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_DELETE_TABLET_RESULT; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        Success = true;
        TEvTabletBase::TEvDeleteTabletResult* msg = Result->Get();
        YDB_LOG_DEBUG("THive::TTxDeleteTabletResult::Execute processing delete tablet result",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)});
        TLeaderTabletInfo* tablet = Self->FindTabletEvenInDeleting(TabletId);
        if (tablet != nullptr) {
            if (msg->Status == NKikimrProto::OK) {
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::Metrics>().Key(tablet->Id, 0).Delete();
                for (const TTabletChannelInfo& channelInfo : tablet->TabletStorageInfo->Channels) {
                    auto& pool = Self->GetStoragePool(tablet->GetChannelStoragePoolName(channelInfo));
                    for (const TTabletChannelInfo::THistoryEntry& historyInfo : channelInfo.History) {
                        const TStoragePoolInfo::THistoryEntry entry{TabletId, channelInfo.Channel, historyInfo.FromGeneration};
                        pool.RemainingHistory.erase(entry);
                        if (DeletedGroupsByPool[pool.Name].insert(historyInfo.GroupID).second) {
                            ++pool.PendingHistoryRemovals[historyInfo.GroupID];
                        }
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
                TVector<TActorId> storageInfoSubscribers;
                storageInfoSubscribers.swap(tablet->StorageInfoSubscribers);
                for (const TActorId& subscriber : storageInfoSubscribers) {
                    SideEffects.Send(
                        subscriber,
                        new TEvHive::TEvGetTabletStorageInfoResult(TabletId, NKikimrProto::ERROR, "Tablet deleted"));
                }
                TActorId unlockedFromActor = tablet->ClearLockedToActor();
                if (unlockedFromActor) {
                    // Notify lock owner that lock has been lost
                    SideEffects.Send(unlockedFromActor, new TEvHive::TEvLockTabletExecutionLost(TabletId, NKikimrHive::LOCK_LOST_REASON_TABLET_DELETED));
                }
                Self->PendingCreateTablets.erase({tablet->Owner.first, tablet->Owner.second});
                Self->DeleteTablet(tablet->Id);
            } else {
                Success = false;
                YDB_LOG_WARN("THive::TTxDeleteTabletResult::Execute retrying delete storage",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", TabletId},
                    {"replyStatus", NKikimrProto::EReplyStatus_Name(msg->Status)});
                if (!(tablet->IsDeleting())) {
                    YDB_LOG_ERROR("THive::TTxDeleteTabletResult::Execute tablet is not in Deleting state",
                        {"logPrefix", GetLogPrefix()},
                        {"tabletId", tablet->Id});
                }
                SideEffects.Schedule(TDuration::MilliSeconds(1000), new TEvHive::TEvInitiateDeleteStorage(tablet->Id));
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxDeleteTabletResult::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId},
            {"sideEffects", SideEffects});
        if (Success) {
            --Self->DeleteTabletInProgress;
            while (!Self->DeleteTabletQueue.empty() && Self->DeleteTabletInProgress < Self->GetMaxDeleteTabletInProgress()) {
                Self->BlockStorageForDelete(Self->DeleteTabletQueue.front(), SideEffects);
                Self->DeleteTabletQueue.pop();
            }
            Self->UpdateCounterDeleteTabletQueueSize();
            Self->UpdateCounterTabletsDeleting();
        }
        for (const auto& [name, groups] : DeletedGroupsByPool) {
            auto& pool = Self->GetStoragePool(name);
            bool checkHistory = false;
            for (auto group : groups) {
                checkHistory |= pool.FinishHistoryRemoval(group);
            }
            if (checkHistory) {
                Self->CheckRemainingHistory(pool, SideEffects);
            }
        }
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateDeleteTabletResult(TEvTabletBase::TEvDeleteTabletResult::TPtr& ev) {
    return new TTxDeleteTabletResult(ev, this);
}

} // NHive
} // NKikimr
