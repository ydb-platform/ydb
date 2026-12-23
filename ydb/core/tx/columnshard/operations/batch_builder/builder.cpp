#include "builder.h"
#include "merger.h"
#include "restore.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/engines/writer/indexed_blob_constructor.h>
#include <ydb/core/tx/columnshard/operations/slice_builder/builder.h>
#include <ydb/core/tx/conveyor/usage/service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/data_events/common/modification_type.h>

#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/formats/arrow/size_calcer.h>

namespace NKikimr::NOlap {

<<<<<<< HEAD
=======
namespace {

using EReadMode = TEvColumnShard::TEvInternalScan::EReadMode;

EReadMode GetInternalScanMode(const NEvWrite::EModificationType modificationType, const NArrow::TContainerWithIndexes<arrow::RecordBatch>& batch,
    const TWritingContext& context) {
    const auto rowsMode = context.GetNoTxWrite() ? EReadMode::RowsOnly : EReadMode::RowsAndConflicts;
    switch (modificationType) {
        case NEvWrite::EModificationType::Upsert:
            if (!context.GetActualSchema()->GetAbsentFields(batch.GetContainer()->schema()).empty()) {
                return rowsMode;
            }
            break;
        case NEvWrite::EModificationType::Insert:
        case NEvWrite::EModificationType::UpsertIncrement:
        case NEvWrite::EModificationType::Increment:
        case NEvWrite::EModificationType::Update:
            return rowsMode;
        case NEvWrite::EModificationType::Replace:
        case NEvWrite::EModificationType::Delete:
            break;
    }

    // A snapshot-isolated blind write must detect writes committed after its snapshot.
    if (context.IsSnapshotIsolated()) {
        return EReadMode::ConflictsOnly;
    }
    return EReadMode::NoScan;
}

}   // namespace

ui64 GetMaxRowSizeBytes() {
    if (!HasAppData()) {
        return NKikimrConfig::TColumnShardConfig::default_instance().GetMaxRowSizeBytes();
    }
    return AppDataVerified().ColumnShardConfig.GetMaxRowSizeBytes();
}

TConclusionStatus CheckRowsSize(const std::shared_ptr<arrow::RecordBatch>& batch, const ui64 limit) {
    // a row is not bigger than its batch
    if (!limit || NArrow::GetBatchDataSize(batch) <= limit) {
        return TConclusionStatus::Success();
    }
    ui64 fixedSize = 0;
    std::vector<const arrow::BinaryArray*> binaryColumns;
    std::vector<std::shared_ptr<arrow::Array>> otherColumns;
    for (auto&& column : batch->columns()) {
        if (const auto* fixedType = dynamic_cast<const arrow::FixedWidthType*>(column->type().get())) {
            fixedSize += (fixedType->bit_width() + 7) / 8;
        } else if (column->type_id() == arrow::Type::BINARY || column->type_id() == arrow::Type::STRING) {
            binaryColumns.emplace_back(static_cast<const arrow::BinaryArray*>(column.get()));
        } else {
            otherColumns.emplace_back(column);
        }
    }
    for (i64 row = 0; row < batch->num_rows(); ++row) {
        ui64 rowSize = fixedSize;
        for (auto&& column : binaryColumns) {
            // the bytes a NULL holds in the buffer are counted as well: they are written to the blob as they are
            rowSize += column->value_length(row);
        }
        for (auto&& column : otherColumns) {
            rowSize += NArrow::GetArrayDataSize(column->Slice(row, 1));
        }
        if (rowSize > limit) {
            return TConclusionStatus::Fail(TStringBuilder() << "row size of " << rowSize << " bytes exceeds the limit of " << limit << " bytes");
        }
    }
    return TConclusionStatus::Success();
}

>>>>>>> dc8c3f8b0bb (8 Mb row limit (#63893))
void TBuildBatchesTask::ReplyError(const TString& message, const NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass errorClass) {
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"problem", "cannot build batch for insert"},
        {"reason", message},
        {"data", WriteData.GetWriteMeta().GetLongTxIdOptional()});
    auto writeDataPtr = std::make_shared<NEvWrite::TWriteData>(std::move(WriteData));
    TWritingBuffer buffer(writeDataPtr->GetBlobsAction(), { std::make_shared<TWriteAggregation>(*writeDataPtr) });
    auto result =
        NColumnShard::TEvPrivate::TEvWriteBlobsResult::Error(NKikimrProto::EReplyStatus::CORRUPTED, std::move(buffer), message, errorClass);
    TActorContext::AsActorContext().Send(Context.GetTabletActorId(), result.release());
}

void TBuildBatchesTask::DoExecute(const std::shared_ptr<ITask>& /*taskPtr*/) {
    YDB_LOG_CREATE_CONTEXT(
        {"scope", "TBuildBatchesTask::DoExecute"});
    if (!Context.IsActive()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "abort_external"});
        ReplyError(TStringBuilder{} << "writing aborted, reason: " << Context.GetErrorMessage(),
            NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
        return;
    }
    TConclusion<std::shared_ptr<arrow::RecordBatch>> batchConclusion = WriteData.GetData()->ExtractBatch();
    if (batchConclusion.IsFail()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "abort_on_extract"},
            {"reason", batchConclusion.GetErrorMessage()});
        ReplyError("cannot extract incoming batch: " + batchConclusion.GetErrorMessage(),
            NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
        return;
    }
    Context.GetWritingCounters()->OnIncomingData(NArrow::GetBatchDataSize(*batchConclusion));

    auto preparedConclusion =
        Context.GetActualSchema()->PrepareForModification(batchConclusion.DetachResult(), WriteData.GetWriteMeta().GetModificationType());
    if (preparedConclusion.IsFail()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "abort_on_prepare"},
            {"reason", preparedConclusion.GetErrorMessage()});
        ReplyError("cannot prepare incoming batch: " + preparedConclusion.GetErrorMessage(),
            NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Request);
        return;
    }
    auto batch = preparedConclusion.DetachResult();
<<<<<<< HEAD
=======
    const TConclusionStatus sizeConclusion = CheckRowsSize(batch.GetContainer(), GetMaxRowSizeBytes());
    if (sizeConclusion.IsFail()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "abort_on_row_size"},
            {"reason", sizeConclusion.GetErrorMessage()});
        ReplyError("cannot write incoming batch: " + sizeConclusion.GetErrorMessage(),
            NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Request);
        return;
    }
    if (Context.GetPassWriteGate()) {
        NArrow::TSimpleRow minKey(
            NArrow::TColumnOperator().VerifyIfAbsent().Extract(batch.GetContainer(), Context.GetActualSchema()->GetPKColumnNames()), 0);
        const bool needsInternalScan = GetInternalScanMode(WriteData.GetWriteMeta().GetModificationType(), batch, Context) != EReadMode::NoScan;
        TActorContext::AsActorContext().Send(Context.GetTabletActorId(),
            new TEvPassWriteGate(std::move(WriteData), std::move(batch), Context, std::move(minKey), needsInternalScan));
        return;
    }
    StartWritingPreparedBatch(std::move(WriteData), batch, Context);
}
>>>>>>> dc8c3f8b0bb (8 Mb row limit (#63893))

    std::shared_ptr<IMerger> merger;
    bool readOnlyConflicts = false;
    auto handleReplace = [&]() -> bool {
        if (Context.GetNoTxWrite()) {
            NActors::TActivationContext::ActorSystem()->Send(Context.GetBufferizationPortionsActorId(),
                new NWritingPortions::TEvAddInsertedDataToBuffer(
                    std::make_shared<NEvWrite::TWriteData>(WriteData), batch, std::make_shared<TWritingContext>(Context)));
            return false;
        } else if (Context.IsSnapshotIsolated()) {
            merger = std::make_shared<TInsertMerger>(batch, Context.GetActualSchema());
            readOnlyConflicts = true;
            return true;
        } else {
            std::shared_ptr<NConveyor::ITask> task =
                std::make_shared<NOlap::TBuildSlicesTask>(std::move(WriteData), batch.GetContainer(), Context);
            NConveyorComposite::TInsertServiceOperator::SendTaskToExecute(task);
            return false;
        }
    };
    switch (WriteData.GetWriteMeta().GetModificationType()) {
        case NEvWrite::EModificationType::Upsert: {
            const std::vector<std::shared_ptr<arrow::Field>> defaultFields =
                Context.GetActualSchema()->GetAbsentFields(batch.GetContainer()->schema());
            if (defaultFields.empty()) {
                auto proceed = handleReplace();
                if (proceed) {
                    break;
                } else {
                    return;
                }
            } else {
                auto insertionConclusion = Context.GetActualSchema()->CheckColumnsDefault(defaultFields);
                auto conclusion = Context.GetActualSchema()->BuildDefaultBatch(Context.GetActualSchema()->GetIndexInfo().ArrowSchema(), 1, true);
                AFL_VERIFY(!conclusion.IsFail())("error", conclusion.GetErrorMessage());
                auto batchDefault = conclusion.DetachResult();
                NArrow::NMerger::TSortableBatchPosition pos(
                    batchDefault, 0, batchDefault->schema()->field_names(), batchDefault->schema()->field_names(), false);
                merger = std::make_shared<TUpdateMerger>(
                    batch, Context.GetActualSchema(), insertionConclusion.IsSuccess() ? "" : insertionConclusion.GetErrorMessage(), pos);
                break;
            }
        }
        case NEvWrite::EModificationType::Insert: {
            merger = std::make_shared<TInsertMerger>(batch, Context.GetActualSchema());
            break;
        }
        case NEvWrite::EModificationType::UpsertIncrement:
        case NEvWrite::EModificationType::Increment:
        case NEvWrite::EModificationType::Update: {
            merger = std::make_shared<TUpdateMerger>(batch, Context.GetActualSchema(), "");
            break;
        }
        case NEvWrite::EModificationType::Replace:
        case NEvWrite::EModificationType::Delete: {
            auto proceed = handleReplace();
            if (proceed) {
                break;
            } else {
                return;
            }
        }
    }
    std::shared_ptr<NDataReader::IRestoreTask> task =
        std::make_shared<NOlap::TModificationRestoreTask>(std::move(WriteData), merger, batch, Context, readOnlyConflicts);
    NActors::TActivationContext::AsActorContext().Register(new NDataReader::TActor(task));
}

}   // namespace NKikimr::NOlap
