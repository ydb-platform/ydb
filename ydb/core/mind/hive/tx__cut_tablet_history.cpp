#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxCutTabletHistory : public TTransactionBase<THive> {
    TEvHive::TEvCutTabletHistory::TPtr Event;
    TSideEffects SideEffects;

public:
    TTxCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev, THive* hive)
        : TBase(hive)
        , Event(ev)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_CUT_TABLET_HISTORY; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        TEvHive::TEvCutTabletHistory* msg = Event->Get();
        auto tabletId = msg->Record.GetTabletID();
        YDB_LOG_DEBUG("THive::TTxCutTabletHistory::Execute cutting tablet channel history",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", tabletId});
        TLeaderTabletInfo* tablet = Self->FindTabletEvenInDeleting(tabletId);
        if (tablet != nullptr && tablet->IsReadyToReassignTablet() && Self->IsCutHistoryAllowed(tablet->Type)) {
            auto channel = msg->Record.GetChannel();
            Y_ABORT_UNLESS(channel < tablet->TabletStorageInfo->Channels.size());
            TTabletChannelInfo& channelInfo = tablet->TabletStorageInfo->Channels[channel];
            auto fromGeneration = msg->Record.GetFromGeneration();
            auto groupId = msg->Record.GetGroupID();
            auto it = std::find(
                        channelInfo.History.begin(),
                        channelInfo.History.end(),
                        TTabletChannelInfo::THistoryEntry(fromGeneration, groupId));
            if (it != channelInfo.History.end()) {
                auto& histogram = Self->TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
                histogram.DecrementFor(channelInfo.History.size());
                Self->TabletCounters->Cumulative()[NHive::COUNTER_HISTORY_CUT].Increment(1);
                tablet->DeletedHistory.emplace(channel, *it, tablet->KnownGeneration);
                channelInfo.History.erase(it);
                histogram.IncrementFor(channelInfo.History.size());
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::TabletChannelGen>().Key(tabletId, channel, fromGeneration).Update<Schema::TabletChannelGen::DeletedAtGeneration>(tablet->KnownGeneration);
                const auto& pool = Self->GetStoragePool(channelInfo.StoragePool);
                const TStoragePoolInfo::THistoryEntry cut{tabletId, channel, fromGeneration};
                if (pool.RemainingHistory.contains(cut)) {
                    Self->CheckRemainingHistory(pool.Name, {cut}, SideEffects);
                }
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev) {
    return new TTxCutTabletHistory(ev, this);
}

} // NHive
} // NKikimr
