#include "with_appended.h"

#include "counters/general.h"

#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/splitter/batch_slice.h>
#include <ydb/core/tx/columnshard/splitter/settings.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

bool TChangesWithAppend::ShouldCancel(const TColumnEngineForLogs& engine) const {
    for (const auto& portion : GetPortionsToAccess()) {
        const auto truncate = engine.GetGranuleVerified(portion->GetPathId()).GetLastTruncate();
        if (!truncate) {
            continue;
        }
        const auto& appearance = portion->GetAppearanceSnapshotVerified();
        if (appearance <= *truncate) {
            YDB_LOG_INFO("truncate invalidated an input portion",
                {"pathId", portion->GetPathId()},
                {"portionId", portion->GetPortionId()},
                {"appearance", appearance},
                {"truncate", *truncate});
            return true;
        }
    }
    return false;
}

void TChangesWithAppend::DoWriteIndexOnExecute(NColumnShard::TColumnShard* self, TWriteIndexContext& context) {
    THashSet<ui64> usedPortionIds = PortionsToRemove.GetPortionIds();
    if (PortionsToRemove.GetSize() || PortionsToMove.GetSize()) {
        YDB_LOG_VERIFY(FetchedDataAccessors);
        PortionsToRemove.ApplyOnExecute(self, context, *FetchedDataAccessors);
        PortionsToMove.ApplyOnExecute(self, context, *FetchedDataAccessors);
    }
    const auto predRemoveDroppedTable = [this, self](const TWritePortionInfoWithBlobsResult& item) {
        auto& portionInfo = item.GetPortionResult();
        if (!!self && !self->TablesManager.HasTable(portionInfo.GetPortionInfo().GetPathId(), false)) {
            YDB_LOG_WARN("",
                {"event", "skip_inserted_data"},
                {"reason", "table_removed"},
                {"pathId", portionInfo.GetPortionInfo().GetPathId()});
            // The successful write batch still records Keep for these blobs, but no portion will own them.
            for (const auto& blob : item.GetBlobs()) {
                BlobsAction.GetRemoving(blob.GetOperator()->GetStorageId())->DeclareRemove(static_cast<TTabletId>(self->TabletID()),
                    blob.GetBlobIdVerified());
            }
            return true;
        } else {
            return false;
        }
    };
    AppendedPortions.erase(std::remove_if(AppendedPortions.begin(), AppendedPortions.end(), predRemoveDroppedTable), AppendedPortions.end());
    for (auto& portionInfoWithBlobs : AppendedPortions) {
        const auto& portionInfo = portionInfoWithBlobs.GetPortionResult().GetPortionInfoPtr();
        YDB_LOG_VERIFY(usedPortionIds.emplace(portionInfo->GetPortionId()).second,
            {"portionInfo", portionInfo->DebugString(true)});
        context.EngineLogs.GetGranuleVerified(portionInfo->GetPathId()).AppendPortionOnExecute(context.DBWrapper,
            portionInfoWithBlobs.GetPortionResult());
    }
}

void TChangesWithAppend::DoWriteIndexOnComplete(NColumnShard::TColumnShard* self, TWriteIndexCompleteContext& context) {
    if (self) {
        TStringBuilder sb;
        for (auto& portionBuilder : AppendedPortions) {
            auto& portionInfo = portionBuilder.GetPortionResult();
            sb << portionInfo.GetPortionInfo().GetPortionId() << ",";
            switch (portionInfo.GetPortionInfo().GetProduced()) {
                case NOlap::NPortion::EProduced::UNSPECIFIED:
                    Y_ABORT_UNLESS(false);   // unexpected
                case NOlap::NPortion::EProduced::INSERTED:
                    self->Counters.GetTabletCounters()->IncCounter(NColumnShard::COUNTER_INDEXING_PORTIONS_WRITTEN);
                    break;
                case NOlap::NPortion::EProduced::COMPACTED:
                    self->Counters.GetTabletCounters()->IncCounter(NColumnShard::COUNTER_COMPACTION_PORTIONS_WRITTEN);
                    break;
                case NOlap::NPortion::EProduced::SPLIT_COMPACTED:
                    self->Counters.GetTabletCounters()->IncCounter(NColumnShard::COUNTER_SPLIT_COMPACTION_PORTIONS_WRITTEN);
                    break;
                case NOlap::NPortion::EProduced::EVICTED:
                    self->Counters.GetTabletCounters()->IncCounter(NColumnShard::COUNTER_EVICTION_PORTIONS_WRITTEN);
                    break;
                case NOlap::NPortion::EProduced::INACTIVE:
                    Y_ABORT("Unexpected inactive case");
                    break;
            }
        }
        YDB_LOG_DEBUG("",
            {"portions", sb},
            {"taskId", GetTaskIdentifier()});
    }

    if (PortionsToRemove.GetSize() || PortionsToMove.GetSize()) {
        PortionsToRemove.ApplyOnComplete(self, context, *FetchedDataAccessors);
        PortionsToMove.ApplyOnComplete(self, context, *FetchedDataAccessors);
    }
    for (auto& portionBuilder : AppendedPortions) {
        context.EngineLogs.AppendPortion(portionBuilder.GetPortionResultPtr());
    }
}

void TChangesWithAppend::DoCompile(TFinalizationContext& context) {
    YDB_LOG_VERIFY(PortionsToRemove.GetSize() + PortionsToMove.GetSize() + AppendedPortions.size() || NoAppendIsCorrect);
    for (auto&& i : AppendedPortions) {
        auto& constructor = i.GetPortionConstructor().MutablePortionConstructor();
        constructor.SetPortionId(context.NextPortionId());
        constructor.MutableMeta().SetCompactionLevel(GetPortionsToMove().GetTargetCompactionLevel().value_or(0));
    }
}

void TChangesWithAppend::DoOnAfterCompile(const TFinalizationContext& context) {
    for (auto&& i : AppendedPortions) {
        i.FinalizePortionConstructor(context.GetSnapshot());
    }
}

void TChangesWithAppend::DoStart(NColumnShard::TColumnShard& /*self*/) {
}

}   // namespace NKikimr::NOlap
