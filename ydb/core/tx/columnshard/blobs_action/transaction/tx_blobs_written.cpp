#include "tx_blobs_written.h"

#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/common/statistics.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/portions/constructor_portion.h>
#include <ydb/core/tx/columnshard/tracing/write_orbit.h>
#include <ydb/core/tx/columnshard/transactions/locks/write.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NColumnShard {

bool TTxBlobsWritingFinished::DoExecute(TTransactionContext& txc, const TActorContext&) {
    TInstant startTransactionTime = TInstant::Now();
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Execute");
    txc.DB.NoMoreReadsForTx();
    CommitSnapshot = Self->GetSnapshotForNoTxWrites();
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "execute"});
    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "start_execute"});
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    const auto minReadSnapshot = Self->GetMinSnapshotForNewReads();

    const ui64 packOperationId = Pack.GetWriteResults().front().GetWriteMeta().GetWriteId();
    PackBehaviour = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)packOperationId)->GetBehaviour();
    for (auto&& writeResult : Pack.GetWriteResults()) {
<<<<<<< HEAD
        const auto& writeMeta = writeResult.GetWriteMeta();
        AFL_VERIFY(!writeMeta.HasLongTxId());
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        if (!PackBehaviour) {
            PackBehaviour = op->GetBehaviour();
        } else {
            AFL_VERIFY(PackBehaviour == op->GetBehaviour());
        }
    }
    AFL_VERIFY(!!PackBehaviour);
=======
        const ui64 operationId = writeResult.GetWriteMeta().GetWriteId();
        if (PackBehaviour == EOperationBehaviour::NoTxWrite) {
            YDB_LOG_VERIFY(Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)operationId)->GetBehaviour() == EOperationBehaviour::NoTxWrite);
        } else {
            // InsertWriteIds and PortionIds are the whole pack's, so a tx-write pack belongs to one operation
            YDB_LOG_VERIFY(operationId == packOperationId,
                {"packOperationId", packOperationId},
                {"operationId", operationId});
        }
    }
>>>>>>> cbcd76eb966 (CS fast start: C5: insert write ids and uncommitted portions stop depending on loading every portion (#59338))
    auto& granule = index.MutableGranuleVerified(Pack.GetPathId());
    const ui64 firstPKColumnId = Self->TablesManager.GetIndexInfo(*CommitSnapshot).GetPKFirstColumnId();
    NOlap::TDbWrapper dbWrapper(txc.DB, nullptr);
    for (auto&& portion : Pack.MutablePortions()) {
        AFL_VERIFY(portion.GetPortionInfoConstructor()->GetPortionConstructor().GetType() == NOlap::EPortionType::Written);
        auto* constructor =
            static_cast<NOlap::TWrittenPortionInfoConstructor*>(&portion.GetPortionInfoConstructor()->MutablePortionConstructor());
        constructor->SetInsertWriteId(index.BuildNextInsertWriteId(dbWrapper));
        InsertWriteIds.emplace_back(constructor->GetInsertWriteIdVerified());
        portion.Finalize(Self, txc);
        if (PackBehaviour == EOperationBehaviour::NoTxWrite) {
            granule.CommitImmediateOnExecute(txc, *CommitSnapshot, portion.GetPortionInfo(), firstPKColumnId);
        } else {
            PortionIds.emplace_back(portion.GetPortionInfo().GetPortionInfo().GetPortionId());
            granule.InsertPortionOnExecute(txc, portion.GetPortionInfoPtr(), firstPKColumnId);
        }
    }

    NOlap::TBlobManagerDb blobManagerDb(txc.DB);
    if (WritingActions) {
        WritingActions->OnExecuteTxAfterWrite(*Self, blobManagerDb, true);
    }
    std::set<TOperationWriteId> operationIds;
    for (auto&& writeResult : Pack.GetWriteResults()) {
        const auto& writeMeta = writeResult.GetWriteMeta();
        auto op = Self->OperationsManager->GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        if (!operationIds.emplace(op->GetWriteId()).second) {
            continue;
        }
        AFL_VERIFY(Self->TablesManager.IsReadyForFinishWrite(writeMeta.GetPathId().InternalPathId, minReadSnapshot));
        Y_ABORT_UNLESS(op->GetStatus() == EOperationStatus::Started);
        if (op->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
            op->OnWriteFinish(txc, {}, {}, true);
        } else {
            op->OnWriteFinish(txc, InsertWriteIds, PortionIds, false);
            Self->OperationsManager->LinkInsertWriteIdToOperationWriteId(InsertWriteIds, op->GetWriteId());
        }
        if (op->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
            auto ev = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID());
            AddTableAccessStatsToTxStats(*ev->Record.MutableTxStats(), writeMeta.GetPathId().SchemeShardLocalPathId.GetRawValue(),
                writeResult.GetRecordsCount(), writeResult.GetDataSize(), op->GetModificationType(), Self->TabletID());
            Results.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());

            if (!writeResult.GetNoDataToWrite() && Self->GetOperationsManager().HasReadLocks(writeMeta.GetPathId().InternalPathId)) {
                // detect active reads which the given noTxWrite has conflicts with
                auto evWrite = std::make_shared<NOlap::NTxInteractions::TEvWriteWriter>(writeMeta.GetPathId().InternalPathId,
                    writeResult.GetPKBatchVerified(), Self->GetIndexOptional()->GetVersionedIndex().GetPrimaryKey());
                Self->GetOperationsManager().AddEventForLock(*Self, op->GetLockId(), evWrite);
                // No tx writes (bulk upsert) must break decent/proper txs.
                // Decent/proper txs asked for isolation, so we have to give them isolation.
                Self->OperationsManager->BreakConflictingTxs(op->GetLockId());
            }
        } else {
            auto& info = Self->OperationsManager->GetLockVerified(op->GetLockId());
            NKikimrDataEvents::TLock lock;
            lock.SetLockId(op->GetLockId());
            lock.SetDataShard(Self->TabletID());
            lock.SetGeneration(info.GetGeneration());
            lock.SetCounter(info.GetInternalGenerationCounter());
            writeMeta.GetPathId().SchemeShardLocalPathId.ToProto(lock);
            auto ev = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID(), op->GetLockId(), lock);
            AddTableAccessStatsToTxStats(*ev->Record.MutableTxStats(), writeMeta.GetPathId().SchemeShardLocalPathId.GetRawValue(),
                writeResult.GetRecordsCount(), writeResult.GetDataSize(), op->GetModificationType(), Self->TabletID());
            Results.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());
        }
    }
    TransactionTime = TInstant::Now() - startTransactionTime;
    return true;
}

void TTxBlobsWritingFinished::DoComplete(const TActorContext& ctx) {
    TInstant startCompleteTime = TInstant::Now();
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Complete");
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "complete"});
    const auto now = TMonotonic::Now();
    if (WritingActions) {
        WritingActions->OnCompleteTxAfterWrite(*Self, true);
    }

    for (auto&& i : Results) {
        i.DoSendReply(ctx);
    }
    std::set<TInternalPathId> pathIds;
    for (auto&& writeResult : Pack.GetWriteResults()) {
        const auto& writeMeta = writeResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        if (writeResult.GetNoDataToWrite()) {
            continue;
        }
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        pathIds.emplace(op->GetPathId().InternalPathId);
        if (op->GetBehaviour() == EOperationBehaviour::WriteWithLock &&
            Self->GetOperationsManager().HasReadLocks(writeMeta.GetPathId().InternalPathId)) {
            // detect active reads which the given tx has conflicts with
            auto evWrite = std::make_shared<NOlap::NTxInteractions::TEvWriteWriter>(writeMeta.GetPathId().InternalPathId,
                writeResult.GetPKBatchVerified(), Self->GetIndexOptional()->GetVersionedIndex().GetPrimaryKey());
            Self->GetOperationsManager().AddEventForLock(*Self, op->GetLockId(), evWrite);
        }
    }
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto& granule = index.MutableGranuleVerified(Pack.GetPathId());
    for (auto&& portion : Pack.GetPortions()) {
        // make the portions visible as uncommitted for reads
        granule.InsertPortionOnComplete(portion.GetPortionInfoPtr(), index);
    }
    if (PackBehaviour == EOperationBehaviour::NoTxWrite) {
        // make the portions visible as committed for reads
        for (auto&& i : InsertWriteIds) {
            granule.CommitPortionOnComplete(i, index);
        }
    }
    for (auto&& writeResult : Pack.GetWriteResults()) {
        const auto& writeMeta = writeResult.GetWriteMeta();
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        if (op->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
            AFL_VERIFY(CommitSnapshot);
            Self->OperationsManager->CommitTransactionOnComplete(*Self, 0, op->GetLockId(), *CommitSnapshot);
            Self->Counters.GetTabletCounters()->IncCounter(COUNTER_IMMEDIATE_TX_COMPLETED);
        } else {
            Self->GetOperationsManager().SetOperationFinished(op->GetWriteId());
            Self->MaybeAbortTransaction(op->GetLockId());
        }
        Self->Counters.GetCSCounters().OnWriteTxComplete(now - writeMeta.GetWriteStartInstant());
        Self->Counters.GetCSCounters().OnSuccessWriteResponse();
        writeMeta.OnStage(NEvWrite::EWriteStage::Finished);
        const TString type = op->GetBehaviour() == EOperationBehaviour::NoTxWrite ? "no_tx_write" : "tx_write";
        TrackWriteFinished(writeMeta, type, TransactionTime, TInstant::Now() - startCompleteTime, TInstant::Now() - StartTime);
    }
    Self->SetupCompaction(pathIds);
}

TTxBlobsWritingFinished::TTxBlobsWritingFinished(TColumnShard* self, const NKikimrProto::EReplyStatus /* writeStatus */,
    const std::shared_ptr<NOlap::IBlobsWritingAction>& writingActions, TInsertedPortions&& pack)
    : TBase(self, "TTxBlobsWritingFinished")
    , Pack(std::move(pack))
    , WritingActions(writingActions)
    , StartTime(TInstant::Now())
{
}

bool TTxBlobsWritingFailed::DoExecute(TTransactionContext& /* txc */, const TActorContext& /* ctx */) {
    for (auto&& wResult : Pack.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        AFL_VERIFY(!writeMeta.HasLongTxId());
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->GetOperationsManager().SetOperationFinished(op->GetWriteId());

        const auto status = wResult.IsInternalError() ? NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR
                                                      : NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
        TrackWriteFailed(writeMeta, "tx_write", ToString(status), wResult.GetErrorMessage());
        auto ev = NEvents::TDataEvents::TEvWriteResult::BuildError(Self->TabletID(), op->GetLockId(), status, wResult.GetErrorMessage());
        Results.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());
    }
    return true;
}

void TTxBlobsWritingFailed::DoComplete(const TActorContext& ctx) {
    for (auto&& i : Results) {
        i.DoSendReply(ctx);
        Self->Counters.GetCSCounters().OnFailedWriteResponse(EWriteFailReason::PutBlob);
    }
    for (auto&& wResult : Pack.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Aborted);
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->TransactionToAbort(op->GetLockId());
    }
}

}   // namespace NKikimr::NColumnShard
