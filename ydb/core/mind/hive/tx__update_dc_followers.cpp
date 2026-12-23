#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxProcessUpdateFollowers : public TTransactionBase<THive> {
    TSideEffects SideEffects;

    static constexpr size_t MAX_UPDATES_PROCESSED = 1000;
public:
    TTxProcessUpdateFollowers(THive* hive)
        : TBase(hive)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_UPDATE_DC_FOLLOWERS; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxProcessUpdateFollowers::Execute processing pending follower updates",
            {"logPrefix", GetLogPrefix()});
        NIceDb::TNiceDb db(txc.DB);
        SideEffects.Reset(Self->SelfId());
        // precharge before popping updates: the processing loop below can't be restarted
        bool ready = true;
        const auto& pendingUpdates = Self->PendingFollowerUpdates.Updates;
        for (size_t i = 0; i < pendingUpdates.size() && i < MAX_UPDATES_PROCESSED; ++i) {
            const auto& op = pendingUpdates[i];
            if (op.Action == TFollowerUpdates::EAction::Update) {
                ready &= db.Table<Schema::TabletFollowerTablet>().Key(op.TabletId).Select().IsReady();
            }
        }
        if (!ready) {
            return false;
        }
        for (size_t i = 0; !Self->PendingFollowerUpdates.Empty() && i < MAX_UPDATES_PROCESSED; ++i) {
            auto op = Self->PendingFollowerUpdates.Pop();
            TTabletInfo* tablet = Self->FindTablet(op.TabletId);
            auto& dc = Self->DataCenters[op.DataCenter];
            if (tablet == nullptr) {
                continue;
            }
            switch (op.Action) {
                case TFollowerUpdates::EAction::Create:
                {
                    if (!dc.IsRegistered()) {
                        continue;
                    }
                    TFollowerGroup& group = tablet->AsLeader().GetFollowerGroup(op.GroupId);
                    auto& followers = dc.Followers[{op.TabletId.first, op.GroupId}];
                    if (group.GetFollowerCountForDataCenter(op.DataCenter) <= followers.size()) {
                        continue;
                    }
                    TFollowerTabletInfo& follower = tablet->AsLeader().AddFollower(group);
                    follower.NodeFilter.AllowedDataCenters.Clear();
                    follower.NodeFilter.AllowedDataCenters.AddDataCenter(op.DataCenter);
                    follower.Statistics.SetLastAliveTimestamp(TlsActivationContext->Now().MilliSeconds());
                    db.Table<Schema::TabletFollowerTablet>().Key(op.TabletId.first, follower.Id).Update(
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::GroupID>(follower.FollowerGroup.Id),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::FollowerNode>(0),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::Statistics>(follower.Statistics),
                                NIceDb::TUpdate<Schema::TabletFollowerTablet::DataCenter>(op.DataCenter));
                    follower.InitTabletMetrics();
                    follower.BecomeStopped(EHiveEventReason::InitialState);
                    follower.InitiateBoot();
                    followers.push_back(std::prev(tablet->AsLeader().Followers.end()));
                    YDB_LOG_DEBUG("THive::TTxProcessUpdateFollowers::Execute created follower",
                        {"logPrefix", GetLogPrefix()},
                        {"followerTabletId", follower.GetFullTabletId()});
                    break;
                }
                case TFollowerUpdates::EAction::Update:
                {
                    // This is updated in memory in LoadEverything
                    auto rowset = db.Table<Schema::TabletFollowerTablet>().Key(op.TabletId).Select();
                    Y_ABORT_UNLESS(rowset.IsReady(), "%s", (TStringBuilder() << "follower " << op.TabletId << " was not precharged").data());
                    Y_ABORT_UNLESS(rowset.IsValid(), "%s", (TStringBuilder() << "trying to update tablet " << op.TabletId).data());
                    db.Table<Schema::TabletFollowerTablet>().Key(op.TabletId).Update<Schema::TabletFollowerTablet::DataCenter>(op.DataCenter);
                    break;
                }
                case TFollowerUpdates::EAction::Delete:
                {
                    if (dc.IsRegistered()) {
                        continue;
                    }
                    db.Table<Schema::TabletFollowerTablet>().Key(op.TabletId).Delete();
                    db.Table<Schema::Metrics>().Key(op.TabletId).Delete();
                    tablet->InitiateStop(SideEffects, EHiveEventReason::FollowerRemoved);
                    auto& followers = dc.Followers[{op.TabletId.first, op.GroupId}]; // Note: there are at most 3 followers here, see TPartitionConfigMerger
                    auto iter = std::find_if(followers.begin(), followers.end(), [tabletId = op.TabletId](const auto& fw) {
                        return fw->GetFullTabletId() == tabletId;
                    });
                    Y_ABORT_UNLESS(iter != followers.end());
                    auto& leader = tablet->GetLeader();
                    tablet->RemoveMonitoringRunningTablet();
                    leader.Followers.erase(*iter);
                    followers.erase(iter);
                    Self->UpdateCounterTabletsTotal(-1);
                    break;
                }
            }
        }
        if (Self->PendingFollowerUpdates.Empty()) {
            Self->ProcessFollowerUpdatesScheduled = false;
        } else {
            SideEffects.Send(Self->SelfId(), new TEvPrivate::TEvUpdateFollowers);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateProcessUpdateFollowers() {
    return new TTxProcessUpdateFollowers(this);
}

} // NHive
} // NKikimr
