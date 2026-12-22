#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxCutTabletHistory : public TTransactionBase<THive> {
    const TStoragePoolInfo::THistoryEntry Cut;
    ui32 GroupId;
    bool Removed = false;
    TString PoolName;

public:
    TTxCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev, THive* hive)
        : TBase(hive)
        , Cut{ev->Get()->Record.GetTabletID(), ev->Get()->Record.GetChannel(), ev->Get()->Record.GetFromGeneration()}
        , GroupId(ev->Get()->Record.GetGroupID())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_CUT_TABLET_HISTORY; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxCutTabletHistory::Execute cutting tablet channel history",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", Cut.Tablet});
        auto* tablet = Self->FindTabletEvenInDeleting(Cut.Tablet);
        if (!tablet || !tablet->IsReadyToReassignTablet() || !Self->IsCutHistoryAllowed(tablet->Type)) {
            return true;
        }

        Y_ABORT_UNLESS(Cut.Channel < tablet->TabletStorageInfo->Channels.size());
        auto& channel = tablet->TabletStorageInfo->Channels[Cut.Channel];
        const auto it = std::ranges::find(channel.History, TTabletChannelInfo::THistoryEntry(Cut.Generation, GroupId));
        if (it == channel.History.end()) {
            return true;
        }

        GroupId = it->GroupID; // Zero in the request matches any group at this generation.
        PoolName = tablet->GetChannelStoragePoolName(channel);
        auto& pool = Self->GetStoragePool(PoolName);
        ++pool.PendingHistoryRemovals[GroupId];
        pool.RemainingHistory.erase(Cut);
        Removed = true;

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::TabletChannelGen>().Key(Cut.Tablet, Cut.Channel, Cut.Generation)
            .Update<Schema::TabletChannelGen::DeletedAtGeneration>(tablet->KnownGeneration);
        auto& histogram = Self->TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
        histogram.DecrementFor(channel.History.size());
        tablet->DeletedHistory.emplace(Cut.Channel, *it, tablet->KnownGeneration);
        channel.History.erase(it);
        histogram.IncrementFor(channel.History.size());
        Self->TabletCounters->Cumulative()[NHive::COUNTER_HISTORY_CUT].Increment(1);
        return true;
    }

    void Complete(const TActorContext&) override {
        if (Removed) {
            auto& pool = Self->GetStoragePool(PoolName);
            if (pool.FinishHistoryRemoval(GroupId)) {
                Self->CheckRemainingHistory(pool);
            }
        }
    }
};

ITransaction* THive::CreateCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev) {
    return new TTxCutTabletHistory(ev, this);
}

} // NHive
} // NKikimr
