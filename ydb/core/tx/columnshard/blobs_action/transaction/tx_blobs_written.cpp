#include "tx_blobs_written.h"

#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/common/statistics.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/tracing/write_orbit.h>
#include <ydb/core/tx/columnshard/transactions/locks/write.h>

#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/formats/arrow/size_calcer.h>

namespace NKikimr::NColumnShard {

TTxBlobsWritingFinished::TTxBlobsWritingFinished(
    TColumnShard* self, const std::shared_ptr<NOlap::IBlobsWritingAction>& blobWriteCompletion, TInsertedPortions&& portionsToInsert)
    : TExtendedTransactionBase(self, "TTxBlobsWritingFinished")
    , PortionsToInsert(std::move(portionsToInsert))
    , BlobWriteCompletion(blobWriteCompletion)
{
}

bool TTxBlobsWritingFinished::DoExecute(TTransactionContext& txc, const TActorContext& ctx) {
    const auto operationId = static_cast<TOperationWriteId>(PortionsToInsert.GetWriteResults().front().GetWriteMeta().GetWriteId());
    if (Self->GetOperationsManager().GetOperationVerified(operationId)->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
        ImmediateWrite = PrepareNoTxWrite(txc, ctx);
    } else {
        ImmediateWrite = std::make_unique<TWriteWithLock>(Self, std::move(PortionsToInsert), StartTime);
    }

    if (ImmediateWrite) {
        ImmediateWrite->Execute(txc, ctx);
    }
    if (BlobWriteCompletion) {
        NOlap::TBlobManagerDb db(txc.DB);
        BlobWriteCompletion->OnExecuteTxAfterWrite(*Self, db, ShouldKeepBlobs());
    }
    return true;
}

void TTxBlobsWritingFinished::DoComplete(const TActorContext& ctx) {
    if (BlobWriteCompletion) {
        BlobWriteCompletion->OnCompleteTxAfterWrite(*Self, ShouldKeepBlobs());
        BlobWriteCompletion.reset();
    }
    if (ImmediateWrite) {
        ImmediateWrite->Complete(ctx);
    } else {
        YDB_LOG_VERIFY(QueuedWrite);
        QueuedWrite->OnEnqueueComplete();
    }
}

std::unique_ptr<TNoTxWrite> TTxBlobsWritingFinished::PrepareNoTxWrite(TTransactionContext& txc, const TActorContext& ctx) {
    const auto pathId = PortionsToInsert.GetPathId();
    const bool noPortions = PortionsToInsert.GetPortions().empty();
    auto noTxWrite = std::make_unique<TNoTxWrite>(Self, std::move(PortionsToInsert), StartTime);
    if (noPortions) {
        return noTxWrite;   // An empty write needs no commit snapshot.
    }

    const auto plan = noTxWrite->AssignCommitSnapshot();
    if (!plan.MustQueue) {
        return noTxWrite;   // The write can publish at its assigned snapshot now.
    }
    if (!Self->TablesManager.IsTableAvailableAt(pathId, plan.Snapshot)) {
        return noTxWrite;   // Immediate execution reports the table error before we keep any blobs.
    }

    YDB_LOG_VERIFY(BlobWriteCompletion);
    QueuedWrite = std::move(noTxWrite);
    QueuedWrite->PrepareForQueue(txc, *BlobWriteCompletion);
    Self->GetProgressTxController().QueueNoTxWrite(plan.Snapshot, QueuedWrite);
    Self->EnqueueProgressTx(ctx);
    return nullptr;
}

bool TTxBlobsWritingFinished::ShouldKeepBlobs() const {
    return !ImmediateWrite || !ImmediateWrite->HasFailed();
}

TWriteBase::TWriteBase(TColumnShard* self, TInsertedPortions&& portionsToInsert, TInstant startTime)
    : Self(self)
    , PortionsToInsert(std::move(portionsToInsert))
    , WritesCount(PortionsToInsert.GetWriteResults().size())
    , StartTime(startTime)
{
    // GetDataSize() returns the exact number of bytes the write gate reserved for each request before batching.
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        BytesReservedInOverloadManager += result.GetDataSize();
    }
}

void TWriteBase::Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    TInstant startTransactionTime = TInstant::Now();
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Execute");
    txc.DB.NoMoreReadsForTx();
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "execute"});
    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "start_execute"});
    DoExecute(txc, ctx);
    if (FailedWrite) {
        return;
    }
    NOlap::TDbWrapper db(txc.DB, nullptr);
    Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().GetDataStats()->PersistEssentials(db);
    TransactionTime = TInstant::Now() - startTransactionTime;
}

void TWriteBase::Complete(const TActorContext& ctx) {
    TInstant startCompleteTime = TInstant::Now();
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Complete");
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "complete"});
    const auto now = TMonotonic::Now();
    Self->Counters.GetWritesMonitor()->OnFinishWrite(BytesReservedInOverloadManager, WritesCount);
    if (FailedWrite) {
        FailedWrite->DoComplete(ctx);
        return;
    }

    for (auto& reply : PendingReplies) {
        reply.Send(ctx);
    }
    std::set<TInternalPathId> pathIds;
    for (auto&& writeResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = writeResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        if (writeResult.GetNoDataToWrite()) {
            continue;
        }
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        pathIds.emplace(op->GetPathId().InternalPathId);
        if (op->GetBehaviour() == EOperationBehaviour::WriteWithLock) {
            RecordWriteForReadLocks(writeResult, *op);
        }
    }
    InstallPortions();
    for (auto&& writeResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = writeResult.GetWriteMeta();
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        FinishOperation(*op);
        Self->Counters.GetCSCounters().OnWriteTxComplete(now - writeMeta.GetWriteStartInstant());
        Self->Counters.GetCSCounters().OnSuccessWriteResponse();
        writeMeta.OnStage(NEvWrite::EWriteStage::Finished);
        const TString type = op->GetBehaviour() == EOperationBehaviour::NoTxWrite ? "no_tx_write" : "tx_write";
        TrackWriteFinished(writeMeta, type, TransactionTime, TInstant::Now() - startCompleteTime, TInstant::Now() - StartTime);
    }
    Self->SetupCompaction(pathIds);
}

bool TWriteBase::RecordWriteForReadLocks(const TWriteResult& result, const TWriteOperation& op) {
    const auto pathId = result.GetWriteMeta().GetPathId().InternalPathId;
    if (result.GetNoDataToWrite() || !Self->OperationsManager->HasReadLocks(pathId)) {
        return false;
    }
    auto event = std::make_shared<NOlap::NTxInteractions::TEvWriteWriter>(
        pathId, result.GetPKBatchVerified(), Self->GetIndexOptional()->GetVersionedIndex().GetPrimaryKey());
    Self->OperationsManager->AddEventForLock(*Self, op.GetLockId(), event);
    return true;
}

void TWriteBase::AddWriteReply(
    const TWriteResult& result, const TWriteOperation& op, std::unique_ptr<NEvents::TDataEvents::TEvWriteResult> reply) {
    const auto& meta = result.GetWriteMeta();
    AddTableAccessStatsToTxStats(*reply->Record.MutableTxStats(), meta.GetPathId().SchemeShardLocalPathId.GetRawValue(),
        result.GetRecordsCount(), result.GetDataSize(), op.GetModificationType(), Self->TabletID());
    PendingReplies.emplace_back(std::move(reply), meta.GetSource(), op.GetCookie());
}

void TWriteWithLock::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_VERIFY(Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), Self->GetMinSnapshotForNewReads()));
    const auto& first = PortionsToInsert.GetWriteResults().front();
    const auto operationId = first.GetWriteMeta().GetWriteId();
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        YDB_LOG_VERIFY(result.GetWriteMeta().GetWriteId() == operationId,
            {"packOperationId", operationId}, {"operationId", result.GetWriteMeta().GetWriteId()});
    }

    auto& granule = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().MutableGranuleVerified(PortionsToInsert.GetPathId());
    std::vector<TInsertWriteId> insertWriteIds;
    std::vector<ui64> portionIds;
    for (auto& portion : PortionsToInsert.MutablePortions()) {
        insertWriteIds.emplace_back(portion.Finalize(Self, txc));
        portionIds.emplace_back(portion.GetPortionInfo().GetPortionInfo().GetPortionId());
        granule.InsertPortionOnExecute(txc, portion.GetPortionInfoPtr());
    }

    auto op = Self->OperationsManager->GetOperationVerified(static_cast<TOperationWriteId>(operationId));
    Y_ABORT_UNLESS(op->GetStatus() == EOperationStatus::Started);
    op->OnWriteFinish(txc, insertWriteIds, portionIds, false);
    Self->OperationsManager->LinkInsertWriteIdToOperationWriteId(insertWriteIds, op->GetWriteId());

    const auto& info = Self->OperationsManager->GetLockVerified(op->GetLockId());
    NKikimrDataEvents::TLock lock;
    lock.SetLockId(op->GetLockId());
    lock.SetDataShard(Self->TabletID());
    lock.SetGeneration(info.GetGeneration());
    lock.SetCounter(info.GetInternalGenerationCounter());
    first.GetWriteMeta().GetPathId().SchemeShardLocalPathId.ToProto(lock);
    AddWriteReply(first, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID(), op->GetLockId(), lock));
}

void TWriteWithLock::InstallPortions() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto& granule = index.MutableGranuleVerified(PortionsToInsert.GetPathId());
    for (const auto& portion : PortionsToInsert.GetPortions()) {
        granule.InsertPortionOnComplete(portion.GetPortionInfoPtr(), index);
    }
}

void TWriteWithLock::FinishOperation(const TWriteOperation& op) {
    Self->GetOperationsManager().SetOperationFinished(op.GetWriteId());
    Self->MaybeAbortTransaction(op.GetLockId());
}

TSnapshotOrdering::TNoTxWritePlan TNoTxWrite::AssignCommitSnapshot() {
    const auto plan = Self->SnapshotOrdering.GetPlanForNoTxWrite(Self->GetProgressTxController());
    CommitSnapshot = plan.Snapshot;
    return plan;
}

void TNoTxWrite::PrepareForQueue(NTabletFlatExecutor::TTransactionContext& txc, const NOlap::IBlobsWritingAction& blobWriteCompletion) {
    // We only need the keys to check read locks at commit. A shared Arrow buffer would keep the other columns in memory too.
    for (auto& result : PortionsToInsert.MutableWriteResults()) {
        result.DetachPrimaryKeysFromPayload();
    }

    NOlap::TBlobManagerDb db(txc.DB);
    for (const auto& [id, _] : blobWriteCompletion.GetBlobsForWrite()) {
        db.AddPendingNoTxBlob(id);
        PendingBlobs.push_back(id);
    }
    QueuedMemoryUsage = CalculateQueuedMemoryUsage();
}

void TNoTxWrite::OnEnqueueComplete() {
    // The serialized blobs have already been released, so only the queued write needs a memory reservation.
    Self->Counters.GetWritesMonitor()->AdjustWriteSize(BytesReservedInOverloadManager, QueuedMemoryUsage);
    BytesReservedInOverloadManager = QueuedMemoryUsage;
}

ui64 TNoTxWrite::CalculateQueuedMemoryUsage() const {
    ui64 bytes = sizeof(*this) + PendingBlobs.capacity() * sizeof(NOlap::TUnifiedBlobId);
    const auto& results = PortionsToInsert.GetWriteResults();
    bytes += results.capacity() * sizeof(TWriteResult);
    for (const auto& result : results) {
        bytes += sizeof(NEvWrite::TWriteMeta);
        if (result.GetNoDataToWrite()) {
            continue;
        }
        // Avoid GetBatchMemorySize(). It calls columns(), which can allocate one Arrow array per key column and retain it until the write completes.
        for (const auto& column : result.GetPKBatchVerified()->column_data()) {
            bytes += NArrow::GetArrayMemorySize(column);
        }
    }

    const auto& portions = PortionsToInsert.GetPortions();
    bytes += portions.capacity() * sizeof(TInsertedPortion);
    for (const auto& portion : portions) {
        bytes += portion.GetPortionInfoConstructor()->GetMemoryUsage();
    }
    return bytes;
}

void TNoTxWrite::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    NOlap::TBlobManagerDb db(txc.DB);
    for (const auto& id : PendingBlobs) {
        db.ErasePendingNoTxBlob(id);
    }
    if (PortionsToInsert.GetPortions().empty()) {
        YDB_LOG_VERIFY(!CommitSnapshot);
    } else {
        YDB_LOG_VERIFY(CommitSnapshot);
        if (!Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), *CommitSnapshot)) {
            FailOnUnavailableTable(txc, ctx);
            return;
        }

        auto& granule = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().MutableGranuleVerified(PortionsToInsert.GetPathId());
        for (auto& portion : PortionsToInsert.MutablePortions()) {
            portion.Finalize(Self, txc);
            granule.CommitImmediateOnExecute(txc, *CommitSnapshot, portion.GetPortionInfo());
        }
        Self->SnapshotOrdering.OnNoTxWriteCommitted(*CommitSnapshot);
    }

    std::set<TOperationWriteId> finished;
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto& meta = result.GetWriteMeta();
        const auto id = static_cast<TOperationWriteId>(meta.GetWriteId());
        if (!finished.insert(id).second) {
            continue;
        }
        auto op = Self->OperationsManager->GetOperationVerified(id);
        YDB_LOG_VERIFY(op->GetBehaviour() == EOperationBehaviour::NoTxWrite);
        Y_ABORT_UNLESS(op->GetStatus() == EOperationStatus::Started);
        op->OnWriteFinish(txc, {}, {}, true);
        AddWriteReply(result, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID()));

        if (RecordWriteForReadLocks(result, *op)) {
            Self->OperationsManager->BreakConflictingTxs(op->GetLockId());
        }
    }
}

void TNoTxWrite::FailOnUnavailableTable(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    for (auto& write : PortionsToInsert.MutableWriteResults()) {
        write.SetErrorMessage("Table is unavailable at the write commit snapshot", false);
    }
    std::shared_ptr<NOlap::IBlobsDeclareRemovingAction> removeAction;
    if (!PendingBlobs.empty()) {
        removeAction =
            Self->GetStoragesManager()->GetInsertOperator()->StartDeclareRemovingAction(NOlap::NBlobOperations::EConsumer::WRITING_OPERATOR);
        for (const auto& id : PendingBlobs) {
            removeAction->DeclareSelfRemove(id);
        }
    }
    FailedWrite = std::make_unique<TTxBlobsWritingFailed>(Self, std::move(PortionsToInsert), EWriteFailReason::NoTable, std::move(removeAction));
    FailedWrite->DoExecute(txc, ctx);
}

void TNoTxWrite::InstallPortions() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    for (const auto& portion : PortionsToInsert.GetPortions()) {
        index.AppendPortion(portion.GetPortionInfoPtr());
    }
}

void TNoTxWrite::FinishOperation(const TWriteOperation& op) {
    Self->OperationsManager->CommitTransactionOnComplete(*Self, 0, op.GetLockId());
    Self->Counters.GetTabletCounters()->IncCounter(COUNTER_IMMEDIATE_TX_COMPLETED);
}

bool TTxBlobsWritingFailed::DoExecute(TTransactionContext& txc, const TActorContext& /* ctx */) {
    if (RemoveAction) {
        NOlap::TBlobManagerDb db(txc.DB);
        RemoveAction->OnExecuteTxAfterRemoving(db, true);
    }
    for (auto&& wResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        YDB_LOG_VERIFY(!writeMeta.HasLongTxId());
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->GetOperationsManager().SetOperationFinished(op->GetWriteId());

        const auto status = wResult.IsInternalError() ? NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR
                                                      : NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
        TrackWriteFailed(writeMeta, "tx_write", ToString(status), wResult.GetErrorMessage());
        auto ev = NEvents::TDataEvents::TEvWriteResult::BuildError(Self->TabletID(), op->GetLockId(), status, wResult.GetErrorMessage());
        PendingReplies.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());
    }
    return true;
}

void TTxBlobsWritingFailed::DoComplete(const TActorContext& ctx) {
    if (RemoveAction) {
        RemoveAction->OnCompleteTxAfterRemoving(true);
    }
    for (auto& reply : PendingReplies) {
        reply.Send(ctx);
        Self->Counters.GetCSCounters().OnFailedWriteResponse(Reason);
    }
    for (auto&& wResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Aborted);
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->TransactionToAbort(op->GetLockId());
    }
}

}   // namespace NKikimr::NColumnShard
