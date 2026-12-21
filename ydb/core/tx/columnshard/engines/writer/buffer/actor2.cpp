#include "actor2.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/conveyor/usage/service.h>

namespace NKikimr::NOlap::NWritingPortions {

namespace {

// Zero disables bufferization; an unset value falls back to the proto default.
std::optional<TDuration> GetConfiguredFlushDuration() {
    const ui32 durationMs = AppDataVerified().ColumnShardConfig.GetWritingBufferDurationMs();
    if (!durationMs) {
        return std::nullopt;
    }
    return TDuration::MilliSeconds(durationMs);
}

}   // namespace

TActor::TActor(ui64 tabletId, const TActorId& parent)
    : TabletId(tabletId)
    , ParentActorId(parent)
{
}

void TActor::Bootstrap() {
    Become(&TThis::StateWait);
    FlushDuration = GetConfiguredFlushDuration();
}

void TActor::ScheduleFlush() {
    if (FlushScheduled || !FlushDuration) {
        return;
    }
    Schedule(*FlushDuration, new TEvFlushBuffer);
    FlushScheduled = true;
}

void TActor::Flush() {
    for (auto&& i : Aggregations) {
        i.second.Flush(TabletId);
    }
    Aggregations.clear();
    SumSize = 0;
}

void TActor::Handle(TEvFlushBuffer::TPtr& /*ev*/) {
    FlushScheduled = false;
    FlushDuration = GetConfiguredFlushDuration();
    Flush();
}

// A merged write can drop its last process guard here. Destroy the event in actor context.
void TActor::Handle(TEvAddInsertedDataToBuffer::TPtr ev) {
    auto* evBase = ev->Get();
    YDB_LOG_VERIFY(evBase->GetWriteData()->GetBlobsAction()->GetStorageId() == NOlap::IStoragesManager::DefaultStorageId);
    bool isBulkUpsert = evBase->GetContext()->GetIsBulk();

    SumSize += evBase->GetWriteData()->GetSize();
    const auto& pathId = evBase->GetWriteData()->GetWriteMeta().GetPathId().InternalPathId;
    const ui64 schemaVersion = evBase->GetContext()->GetActualSchema()->GetVersion();
    TAggregationId aggrId(pathId, schemaVersion, evBase->GetWriteData()->GetWriteMeta().GetModificationType(), isBulkUpsert,
        evBase->GetContext()->GetSchedulerPool());
    auto it = Aggregations.find(aggrId);
    if (it == Aggregations.end()) {
        it = Aggregations
                 .emplace(aggrId, TWriteAggregation(*evBase->GetContext(), pathId, evBase->GetWriteData()->GetWriteMeta().GetModificationType()))
                 .first;
    } else {
        it->second.MergeContext(*evBase->GetContext());
    }
    auto& columnShardConfig = AppDataVerified().ColumnShardConfig;
    it->second.AddUnit(TWriteUnit(evBase->GetWriteData(), evBase->GetRecordBatch()));
    const bool forceFlush =
        columnShardConfig.GetOnlyBulkUpsertWritingBuffer() ? !isBulkUpsert || !columnShardConfig.GetBulkUpsertRequireAllColumns() : false;
    FlushDuration = GetConfiguredFlushDuration();
    if (it->second.GetSumSize() > (ui64)columnShardConfig.GetWritingBufferVolumeBytes() || !FlushDuration || forceFlush) {
        SumSize -= it->second.GetSumSize();
        it->second.Flush(TabletId);
        Aggregations.erase(it);
    } else {
        ScheduleFlush();
    }
}

void TWriteAggregation::Flush(const ui64 tabletId) {
    if (Units.size()) {
        Context.GetWritingCounters()->OnAggregationWrite(Units.size(), SumSize);
        std::shared_ptr<NConveyor::ITask> task =
            std::make_shared<TBuildPackSlicesTask>(std::move(Units), Context, PathId, tabletId, ModificationType);
        Context.SendTaskToExecute(task);
        Units.clear();
        SumSize = 0;
    }
}

}   // namespace NKikimr::NOlap::NWritingPortions
