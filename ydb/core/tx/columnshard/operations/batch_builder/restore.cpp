#include "builder.h"
#include "restore.h"

#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/operations/slice_builder/builder.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/conveyor/usage/service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>

#include <ydb/library/formats/arrow/size_calcer.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_RESTORE

namespace NKikimr::NOlap {

std::unique_ptr<TEvColumnShard::TEvInternalScan> TModificationRestoreTask::DoBuildRequestInitiator() const {
    const auto& writeMetaData = WriteData.GetWriteMeta();
    auto request = std::make_unique<TEvColumnShard::TEvInternalScan>(
        writeMetaData.GetPathId(), Context.GetApplyToSnapshot(), Context.GetLockId(), ReadMode);
    request->TaskIdentifier = GetTaskId();
    request->SchemaVersion = Context.GetActualSchema()->GetVersion();
    YDB_LOG_DEBUG("",
        {"event", "restore_start"},
        {"count", IncomingData.HasContainer() ? IncomingData->num_rows() : 0},
        {"taskId", WriteData.GetWriteMeta().GetId()});
    auto pkData = NArrow::TColumnOperator().VerifyIfAbsent().Extract(IncomingData.GetContainer(), Context.GetActualSchema()->GetPKColumnNames());
    request->RangesFilter = TPKRangesFilter::BuildFromRecordBatchLines(pkData);
    for (auto&& i : Context.GetActualSchema()->GetIndexInfo().GetColumnIds(false)) {
        request->AddColumn(i);
    }
    return request;
}

void TRestoredDataMemoryGuard::Add(const ui64 bytes) {
    if (NColumnShard::NOverload::TOverloadManagerServiceOperator::RequestResources(0, bytes) == NColumnShard::NOverload::EResourcesStatus::Ok) {
        Bytes += bytes;
    }
}

void TRestoredDataMemoryGuard::Release() {
    if (Bytes) {
        NColumnShard::NOverload::TOverloadManagerServiceOperator::ReleaseResources(0, Bytes);
        Bytes = 0;
    }
}

TConclusionStatus TModificationRestoreTask::DoOnDataChunk(const std::shared_ptr<arrow::Table>& data) {
    RestoredDataMemory.Add(NArrow::GetTableMemorySize(data));
    auto result = Merger->AddExistsDataOrdered(data);
    if (result.IsFail()) {
        OnError(result.GetErrorMessage(),
            result.GetStatus() == Ydb::StatusIds::PRECONDITION_FAILED ? EErrorClass::ConstraintViolation : EErrorClass::Request);
        return TConclusionStatus::Fail(result.GetErrorMessage());
    }
    return TConclusionStatus::Success();
}

void TModificationRestoreTask::DoOnError(const Ydb::StatusIds::StatusCode status, const TString& errorMessage) {
    OnError(errorMessage, status == Ydb::StatusIds::ABORTED ? EErrorClass::LocksBroken : EErrorClass::Internal);
}

void TModificationRestoreTask::OnError(const TString& errorMessage, const EErrorClass errorClass) {
    RestoredDataMemory.Release();
    if (errorClass == EErrorClass::Internal) {
        YDB_LOG_ERROR("",
            {"event", "restore_data_problems"},
            {"writeId", WriteData.GetWriteMeta().GetWriteId()},
            {"tabletId", GetTabletId()},
            {"message", errorMessage});
    } else {
        YDB_LOG_WARN("",
            {"event", "merge_data_problems"},
            {"writeId", WriteData.GetWriteMeta().GetWriteId()},
            {"tabletId", GetTabletId()},
            {"message", errorMessage});
    }
    SendErrorMessage(errorMessage, errorClass);
}

NKikimr::TConclusionStatus TModificationRestoreTask::DoOnFinished() {
    auto result = Merger->Finish();
    if (result.IsFail()) {
        OnError(result.GetErrorMessage(),
            result.GetStatus() == Ydb::StatusIds::PRECONDITION_FAILED ? EErrorClass::ConstraintViolation : EErrorClass::Request);
        return TConclusionStatus::Fail(result.GetErrorMessage());
    }

    auto batchResult = Merger->BuildResultBatch();
    // a row merged with its stored values can be over the limit even if the incoming part of it is not
    const TConclusionStatus sizeConclusion = CheckRowsSize(batchResult.GetContainer(), GetMaxRowSizeBytes());
    if (sizeConclusion.IsFail()) {
        const TString errorMessage = "cannot write merged batch: " + sizeConclusion.GetErrorMessage();
        OnError(errorMessage, EErrorClass::Request);
        return TConclusionStatus::Fail(errorMessage);
    }
    if (!Context.GetNoTxWrite()) {
        std::shared_ptr<NConveyor::ITask> task =
            std::make_shared<NOlap::TBuildSlicesTask>(std::move(WriteData), batchResult.GetContainer(), Context);
        NConveyorComposite::TInsertServiceOperator::SendTaskToExecute(task);
    } else {
        NActors::TActivationContext::ActorSystem()->Send(Context.GetBufferizationPortionsActorId(),
            new NWritingPortions::TEvAddInsertedDataToBuffer(
                std::make_shared<NEvWrite::TWriteData>(WriteData), batchResult, std::make_shared<TWritingContext>(Context)));
    }
    RestoredDataMemory.Release();
    return TConclusionStatus::Success();
}

TModificationRestoreTask::TModificationRestoreTask(NEvWrite::TWriteData&& writeData, const std::shared_ptr<IMerger>& merger,
    const NArrow::TContainerWithIndexes<arrow::RecordBatch>& incomingData, const TWritingContext& context, const EReadMode readMode)
    : TBase(context.GetTabletId(), context.GetTabletActorId(),
          writeData.GetWriteMeta().GetId() + "::" + ::ToString(writeData.GetWriteMeta().GetWriteId()))
    , WriteData(std::move(writeData))
    , Merger(merger)
    , IncomingData(incomingData)
    , Context(context)
    , ReadMode(readMode)
{
    YDB_LOG_VERIFY(context.GetApplyToSnapshot().Valid());
}

void TModificationRestoreTask::SendErrorMessage(const TString& errorMessage, const EErrorClass errorClass) {
    auto writeDataPtr = std::make_shared<NEvWrite::TWriteData>(std::move(WriteData));
    TWritingBuffer buffer(writeDataPtr->GetBlobsAction(), { std::make_shared<TWriteAggregation>(*writeDataPtr) });
    auto evResult =
        NColumnShard::TEvPrivate::TEvWriteBlobsResult::Error(NKikimrProto::EReplyStatus::CORRUPTED, std::move(buffer), errorMessage, errorClass);
    TActorContext::AsActorContext().Send(Context.GetTabletActorId(), evResult.release());
}

TDuration TModificationRestoreTask::GetTimeout() const {
    static const TDuration criticalTimeoutDuration = TDuration::Seconds(1200);
    if (!HasAppData()) {
        return criticalTimeoutDuration;
    }
    if (!AppDataVerified().ColumnShardConfig.HasRestoreDataOnWriteTimeoutSeconds() ||
        !AppDataVerified().ColumnShardConfig.GetRestoreDataOnWriteTimeoutSeconds()) {
        return criticalTimeoutDuration;
    }
    return TDuration::Seconds(AppDataVerified().ColumnShardConfig.GetRestoreDataOnWriteTimeoutSeconds());
}

}   // namespace NKikimr::NOlap
