#include "builder.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/defs.h>
#include <ydb/core/tx/columnshard/engines/portions/write_with_blobs.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/engines/writer/indexed_blob_constructor.h>
#include <ydb/core/tx/columnshard/tracing/write_orbit.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_WRITE

namespace NKikimr::NOlap {

std::optional<std::vector<NArrow::TSerializedBatch>> TBuildSlicesTask::BuildSlices() {
    if (!OriginalBatch->num_rows()) {
        return std::vector<NKikimr::NArrow::TSerializedBatch>();
    }
    const auto splitSettings = NYDBTest::TControllers::GetColumnShardController()->GetBlobSplitSettings();
    NArrow::TBatchSplittingContext context(splitSettings.GetMaxBlobSize());
    context.SetFieldsForSpecialKeys(WriteData.GetPrimaryKeySchema());
    auto splitResult = NArrow::SplitByBlobSize(OriginalBatch, context);
    if (splitResult.IsFail()) {
        YDB_LOG_WARN("",
            {"event", TStringBuilder() << "cannot split batch in according to limits: " + splitResult.GetErrorMessage()});
        return {};
    }
    auto result = splitResult.DetachResult();
    if (result.size() > 1) {
        for (auto&& i : result) {
            YDB_LOG_DEBUG("",
                {"event", "strange_blobs_splitting"},
                {"blob", i.DebugString()},
                {"originalSize", WriteData.GetSize()});
        }
    }
    return result;
}

void TBuildSlicesTask::ReplyError(const TString& message, const NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass errorClass) {
    YDB_LOG_ERROR("",
        {"event", "error_on_TBuildSlicesTask"},
        {"message", message},
        {"class", (ui32)errorClass});
    WriteData.GetWriteMetaPtr()->OnStage(NEvWrite::EWriteStage::SlicesError);
    auto writeDataPtr = std::make_shared<NEvWrite::TWriteData>(std::move(WriteData));
    TWritingBuffer buffer(writeDataPtr->GetBlobsAction(), { std::make_shared<TWriteAggregation>(*writeDataPtr) });
    auto result =
        NColumnShard::TEvPrivate::TEvWriteBlobsResult::Error(NKikimrProto::EReplyStatus::CORRUPTED, std::move(buffer), message, errorClass);
    TActorContext::AsActorContext().Send(Context->GetTabletActorId(), result.release());
}

void TBuildSlicesTask::DoOnCannotExecute(const TString& reason) {
    ReplyError(reason, NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
}

class TPortionWriteController: public NColumnShard::IWriteController,
                               public NColumnShard::TMonitoringObjectsCounter<TPortionWriteController, true> {
public:
    class TInsertPortion {
    private:
        TWritePortionInfoWithBlobsResult Portion;

    public:
        TWritePortionInfoWithBlobsResult& MutablePortion() {
            return Portion;
        }

        const TWritePortionInfoWithBlobsResult& GetPortion() const {
            return Portion;
        }

        TWritePortionInfoWithBlobsResult&& ExtractPortion() {
            return std::move(Portion);
        }

        TInsertPortion(TWritePortionInfoWithBlobsResult&& portion)
            : Portion(std::move(portion))
        {
        }
    };

private:
    const std::shared_ptr<IBlobsWritingAction> Action;
    std::vector<TInsertPortion> Portions;
    NColumnShard::TWriteResult WriteResult;
    TActorId DstActor;
    ui64 BlobBytes = 0;
    TMonotonic BsWriteStart;

    void DoOnReadyResult(const NActors::TActorContext& ctx, const NColumnShard::TBlobPutResult::TPtr& putResult) override {
        std::vector<NColumnShard::TInsertedPortion> portions;
        for (auto&& i : Portions) {
            portions.emplace_back(i.ExtractPortion());
        }
        const bool success = putResult->GetPutStatus() == NKikimrProto::OK;
        NColumnShard::TrackWriteToBlobStorage(WriteResult.GetWriteMeta(), TMonotonic::Now() - BsWriteStart, BlobBytes, success);
        if (!success) {
            WriteResult.SetErrorMessage("cannot put blob (write controller): " + ::ToString(putResult->GetPutStatus()), true);
        }
        NColumnShard::TInsertedPortions pack({ WriteResult }, std::move(portions));
        auto result =
            std::make_unique<NColumnShard::NPrivateEvents::NWrite::TEvWritePortionResult>(putResult->GetPutStatus(), Action, std::move(pack));
        ctx.Send(DstActor, result.release());
    }

    virtual void DoOnStartSending() override {
        BsWriteStart = TMonotonic::Now();
        NColumnShard::TrackWriteToBlobStorageStart(WriteResult.GetWriteMeta(), BlobBytes);
    }

public:
    TPortionWriteController(const TActorId& dstActor, const std::shared_ptr<IBlobsWritingAction>& action,
        const NColumnShard::TWriteResult& writeResult, std::vector<TInsertPortion>&& portions)
        : Action(action)
        , Portions(std::move(portions))
        , WriteResult(writeResult)
        , DstActor(dstActor)
    {
        for (auto&& p : Portions) {
            for (auto&& b : p.MutablePortion().MutableBlobs()) {
                BlobBytes += b.GetResultBlob().size();
                auto& task = AddWriteTask(TBlobWriteInfo::BuildWriteTask(b.GetResultBlob(), action));
                b.RegisterBlobId(p.MutablePortion(), task.GetBlobId());
            }
        }
    }
};

void TBuildSlicesTask::DoExecute(const std::shared_ptr<ITask>& /*taskPtr*/) {
    const YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE,
              {"tabletId", TabletId},
              {"parentId", Context->GetTabletActorId()},
              {"writeId", WriteData.GetWriteMeta().GetWriteId()},
              {"pathId", WriteData.GetWriteMeta().GetPathId()});
    if (!Context->IsActive()) {
        YDB_LOG_WARN("",
            {"event", "abort_execution"});
        ReplyError(TStringBuilder{} << "execution aborted, reason " << Context->GetErrorMessage(),
            NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
        return;
    }
    if (!OriginalBatch) {
        YDB_LOG_WARN("",
            {"event", "ev_write_bad_data"});
        ReplyError("no data in batch", NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
        return;
    }
    if (OriginalBatch->num_rows() == 0) {
        NColumnShard::TWriteResult wResult(WriteData.GetWriteMetaPtr(), WriteData.GetSize(), nullptr, true, 0);
        NColumnShard::TInsertedPortions pack({ wResult }, {});
        WriteData.GetWriteMetaPtr()->OnStage(NEvWrite::EWriteStage::SlicesReady);
        NColumnShard::TrackWritePrepareBlobs(WriteData.GetWriteMeta(), TDuration::Zero(), 0, TDuration::Zero(), 0);
        NColumnShard::TrackWriteToBlobStorage(WriteData.GetWriteMeta(), TDuration::Zero(), 0, true);
        auto result = std::make_unique<NColumnShard::NPrivateEvents::NWrite::TEvWritePortionResult>(
            NKikimrProto::EReplyStatus::OK, nullptr, std::move(pack));
        NActors::TActivationContext::AsActorContext().Send(Context->GetTabletActorId(), result.release());
    } else {
        std::shared_ptr<arrow::RecordBatch> pkBatch =
            NArrow::TColumnOperator().Extract(OriginalBatch, Context->GetActualSchema()->GetIndexInfo().GetPrimaryKey()->fields());
        auto batches = NArrow::NMerger::TRWSortableBatchPosition::SplitByBordersInIntervalPositions(OriginalBatch,
            Context->GetActualSchema()->GetIndexInfo().GetPrimaryKey()->field_names(), WriteData.GetData()->GetSeparationPoints());
        if (batches.IsFail()) {
            ReplyError(batches.GetErrorMessage(), NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Internal);
            return;
        }
        NColumnShard::TWriteResult wResult(WriteData.GetWriteMetaPtr(), WriteData.GetSize(), pkBatch, false, OriginalBatch->num_rows());
        std::vector<TPortionWriteController::TInsertPortion> portions;
        ISnapshotSchema::TWriteBlobPrepareStats totalStats;
        for (auto&& batch : *batches) {
            if (!batch) {
                continue;
            }
            ISnapshotSchema::TWriteBlobPrepareStats prepareStats;
            auto portionConclusion = Context->GetActualSchema()->PrepareForWrite(Context->GetActualSchema(),
                WriteData.GetWriteMeta().GetPathId().InternalPathId, batch, WriteData.GetWriteMeta().GetModificationType(),
                Context->GetStoragesManager(), Context->GetSplitterCounters(), &prepareStats);
            totalStats.DataDuration += prepareStats.DataDuration;
            totalStats.DataBytes += prepareStats.DataBytes;
            totalStats.IndexDuration += prepareStats.IndexDuration;
            totalStats.IndexBytes += prepareStats.IndexBytes;
            if (portionConclusion.IsFail()) {
                NColumnShard::TrackWritePrepareBlobs(
                    WriteData.GetWriteMeta(), totalStats.DataDuration, totalStats.DataBytes, totalStats.IndexDuration, totalStats.IndexBytes);
                ReplyError(portionConclusion.GetErrorMessage(), NColumnShard::TEvPrivate::TEvWriteBlobsResult::EErrorClass::Request);
                return;
            }
            portions.emplace_back(portionConclusion.DetachResult());
        }
        NColumnShard::TrackWritePrepareBlobs(
            WriteData.GetWriteMeta(), totalStats.DataDuration, totalStats.DataBytes, totalStats.IndexDuration, totalStats.IndexBytes);
        auto writeController = std::make_shared<NOlap::TPortionWriteController>(
            Context->GetTabletActorId(), WriteData.GetBlobsAction(), wResult, std::move(portions));
        WriteData.GetWriteMetaPtr()->OnStage(NEvWrite::EWriteStage::SlicesReady);
        if (WriteData.GetBlobsAction()->NeedDraftTransaction()) {
            TActorContext::AsActorContext().Send(
                Context->GetTabletActorId(), std::make_unique<NColumnShard::TEvPrivate::TEvWriteDraft>(writeController));
        } else {
            TActorContext::AsActorContext().Register(NColumnShard::CreateWriteActor(TabletId, writeController, TInstant::Max()));
        }
    }
}
}   // namespace NKikimr::NOlap
