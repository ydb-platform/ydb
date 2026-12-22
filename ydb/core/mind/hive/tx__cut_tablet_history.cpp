#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxCutTabletHistory : public TTransactionBase<THive> {
    const TStoragePoolInfo::THistoryEntry Cut;
    ui32 GroupId;
    std::optional<ui32> DeletedAtGeneration;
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
        const auto& channel = tablet->TabletStorageInfo->Channels[Cut.Channel];
        const auto it = std::ranges::find(channel.History, TTabletChannelInfo::THistoryEntry(Cut.Generation, GroupId));
        if (it != channel.History.end() && Self->HistoryCutsInFlight.insert(Cut).second) {
            GroupId = it->GroupID; // A request may match any group at this generation.
            DeletedAtGeneration = tablet->KnownGeneration;
            PoolName = tablet->GetChannelStoragePoolName(channel);
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::TabletChannelGen>().Key(Cut.Tablet, Cut.Channel, Cut.Generation)
                .Update<Schema::TabletChannelGen::DeletedAtGeneration>(*DeletedAtGeneration);
        }
        return true;
    }

    void Complete(const TActorContext&) override {
        if (!DeletedAtGeneration) {
            return;
        }
        Self->HistoryCutsInFlight.erase(Cut);
        auto* tablet = Self->FindTabletEvenInDeleting(Cut.Tablet);
        if (!tablet || Cut.Channel >= tablet->TabletStorageInfo->Channels.size()) {
            return;
        }
        auto& history = tablet->TabletStorageInfo->Channels[Cut.Channel].History;
        const auto it = std::ranges::find_if(history, [&](const auto& entry) {
            return entry.FromGeneration == Cut.Generation && entry.GroupID == GroupId;
        });
        if (it == history.end()) {
            return;
        }
        auto& histogram = Self->TabletCounters->Percentile()[NHive::COUNTER_TABLET_CHANNEL_HISTORY_SIZE];
        histogram.DecrementFor(history.size());
        tablet->DeletedHistory.emplace(Cut.Channel, *it, *DeletedAtGeneration);
        history.erase(it);
        histogram.IncrementFor(history.size());
        Self->TabletCounters->Cumulative()[NHive::COUNTER_HISTORY_CUT].Increment(1);

        if (auto* pool = Self->FindStoragePool(PoolName); pool && pool->RemainingHistory.erase(Cut)) {
            Self->CheckRemainingHistory(*pool);
        }
    }
};

ITransaction* THive::CreateCutTabletHistory(TEvHive::TEvCutTabletHistory::TPtr& ev) {
    return new TTxCutTabletHistory(ev, this);
}

} // NHive
} // NKikimr
