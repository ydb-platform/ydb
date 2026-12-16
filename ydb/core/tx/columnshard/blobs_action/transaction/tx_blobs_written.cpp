#include "tx_blobs_written.h"

#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/common/statistics.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/tracing/write_orbit.h>
#include <ydb/core/tx/columnshard/transactions/locks/write.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#include <utility>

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
        Write = std::make_unique<TNoTxWrite>(Self, std::move(PortionsToInsert), StartTime);
    } else {
        Write = std::make_unique<TWriteWithLock>(Self, std::move(PortionsToInsert), StartTime);
    }

    Write->Execute(txc, ctx);
    if (BlobWriteCompletion) {
        NOlap::TBlobManagerDb db(txc.DB);
        BlobWriteCompletion->OnExecuteTxAfterWrite(*Self, db, !Write->HasFailed());
    }
    return true;
}

void TTxBlobsWritingFinished::DoComplete(const TActorContext& ctx) {
    if (BlobWriteCompletion) {
        BlobWriteCompletion->OnCompleteTxAfterWrite(*Self, !Write->HasFailed());
        BlobWriteCompletion.reset();
    }
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Complete");
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "complete"});
    Write->Complete(ctx);
}

struct TWriteCompletionStats {
    const TCountersManager& Counters;
    const TInstant StartTime;
    const TDuration TransactionTime;
    const TInstant StartCompleteTime = TInstant::Now();
    const TMonotonic Now = TMonotonic::Now();

    void RecordSuccess(const NEvWrite::TWriteMeta& meta, EOperationBehaviour behaviour) const {
        Counters.GetCSCounters().OnWriteTxComplete(Now - meta.GetWriteStartInstant());
        Counters.GetCSCounters().OnSuccessWriteResponse();
        const bool noTx = behaviour == EOperationBehaviour::NoTxWrite;
        if (noTx) {
            Counters.GetTabletCounters()->IncCounter(COUNTER_IMMEDIATE_TX_COMPLETED);
        }
        meta.OnStage(NEvWrite::EWriteStage::Finished);
        const auto finishedAt = TInstant::Now();
        TrackWriteFinished(meta, noTx ? "no_tx_write" : "tx_write", TransactionTime, finishedAt - StartCompleteTime, finishedAt - StartTime);
    }
};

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

void TWriteBase::PrepareWriteOperation(NTabletFlatExecutor::TTransactionContext& txc, TWriteOperation& owner) {
    auto& granule = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().MutableGranuleVerified(PortionsToInsert.GetPathId());
    std::vector<TInsertWriteId> insertWriteIds;
    std::vector<ui64> portionIds;
    for (auto& portion : PortionsToInsert.MutablePortions()) {
        insertWriteIds.emplace_back(portion.Finalize(Self, txc));
        portionIds.emplace_back(portion.GetPortionInfo().GetPortionInfo().GetPortionId());
        granule.InsertPortionOnExecute(txc, portion.GetPortionInfoPtr());
    }

    Self->GetOperationsManager().PrepareAndPersistOperation(txc, owner, insertWriteIds, portionIds);
}

void TWriteBase::InstallUncommittedPortions(const TWriteOperation& owner) {
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        RecordWriteForReadLocks(result, owner);
    }

    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto& granule = index.MutableGranuleVerified(PortionsToInsert.GetPathId());
    for (const auto& portion : PortionsToInsert.GetPortions()) {
        granule.InsertPortionOnComplete(portion.GetPortionInfoPtr(), index);
    }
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
    AddWriteStats(*reply->Record.MutableTxStats(), meta.GetPathId().SchemeShardLocalPathId.GetRawValue(), result.GetRecordsCount(),
        result.GetDataSize(), op.GetModificationType(), Self->TabletID());
    PendingReplies.emplace_back(std::move(reply), result.GetWriteMetaPtr());
}

void TWriteBase::ReleaseWriteBytesAndCount() {
    Self->Counters.GetWritesMonitor()->OnFinishWrite(BytesReservedInOverloadManager, WritesCount);
}

void TWriteBase::SendReplies(const TActorContext& ctx) {
    for (auto& reply : PendingReplies) {
        reply.Send(ctx);
    }
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        result.GetWriteMeta().OnStage(NEvWrite::EWriteStage::Replied);
    }
}

void TWriteBase::FinishWrites(const TWriteCompletionStats& stats) {
    std::set<TInternalPathId> pathIds;
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = result.GetWriteMeta();
        if (!result.GetNoDataToWrite()) {
            pathIds.emplace(writeMeta.GetPathId().InternalPathId);
        }
        const auto op = Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(writeMeta.GetWriteId()));
        FinishOperation(*op);
        stats.RecordSuccess(writeMeta, op->GetBehaviour());
    }
    Self->SetupCompaction(pathIds);
}

void TWriteWithLock::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_VERIFY(Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), Self->GetMinSnapshotForNewReads()));
    const auto& first = PortionsToInsert.GetWriteResults().front();
    const auto operationId = first.GetWriteMeta().GetWriteId();
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        YDB_LOG_VERIFY(result.GetWriteMeta().GetWriteId() == operationId,
            {"packOperationId", operationId}, {"operationId", result.GetWriteMeta().GetWriteId()});
    }

    auto op = Self->OperationsManager->GetOperationVerified(static_cast<TOperationWriteId>(operationId));
    PrepareWriteOperation(txc, *op);

    const auto& info = Self->OperationsManager->GetLockVerified(op->GetLockId());
    NKikimrDataEvents::TLock lock;
    lock.SetLockId(op->GetLockId());
    lock.SetDataShard(Self->TabletID());
    lock.SetGeneration(info.GetGeneration());
    lock.SetCounter(info.GetInternalGenerationCounter());
    first.GetWriteMeta().GetPathId().SchemeShardLocalPathId.ToProto(lock);
    AddWriteReply(first, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID(), op->GetLockId(), lock));
}

void TWriteWithLock::Complete(const TActorContext& ctx) {
    const TWriteCompletionStats stats{ Self->Counters, StartTime, TransactionTime };
    ReleaseWriteBytesAndCount();
    SendReplies(ctx);

    const auto operationId = PortionsToInsert.GetWriteResults().front().GetWriteMeta().GetWriteId();
    const auto owner = Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(operationId));
    InstallUncommittedPortions(*owner);
    FinishWrites(stats);
}

void TWriteWithLock::FinishOperation(const TWriteOperation& op) {
    Self->GetOperationsManager().SetOperationFinished(op.GetWriteId());
    Self->MaybeAbortTransaction(op.GetLockId());
}

void TNoTxWrite::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    if (!PortionsToInsert.GetPortions().empty()) {
        const auto plan = Self->SnapshotOrdering.GetPlanForNoTxWrite(Self->GetProgressTxController());
        if (!Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), plan.Snapshot)) {
            return FailOnUnavailableTable(txc, ctx);
        }
        if (plan.MustQueue) {
            return PrepareForQueue(txc, plan.Snapshot);
        }

        auto& granule = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().MutableGranuleVerified(PortionsToInsert.GetPathId());
        for (auto& portion : PortionsToInsert.MutablePortions()) {
            portion.Finalize(Self, txc);
            granule.CommitImmediateOnExecute(txc, plan.Snapshot, portion.GetPortionInfo());
        }
        Self->SnapshotOrdering.OnNoTxWriteCommitted(plan.Snapshot);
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
        op->PrepareImmediate();
        AddWriteReply(result, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID()));

        if (RecordWriteForReadLocks(result, *op)) {
            Self->OperationsManager->BreakConflictingTxs(op->GetLockId());
        }
    }
}

void TNoTxWrite::PrepareForQueue(NTabletFlatExecutor::TTransactionContext& txc, const NOlap::TSnapshot& snapshot) {
    // The write buffer merges data from multiple NoTx operations into one or more portions. Use the first operation to commit them all.
    const auto& first = PortionsToInsert.GetWriteResults().front();
    QueuedBatchOwner = Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(first.GetWriteMeta().GetWriteId()));
    auto& controller = Self->GetProgressTxController();
    controller.ReserveNoTxSnapshot(snapshot);
    // An earlier schema transaction may invalidate this write, so we cannot guarantee its commit yet.
    const bool commitGuaranteed = !controller.HasPendingSchemaTxBefore(snapshot);
    QueuedBatchOwner->SetNoTxCommit(snapshot, commitGuaranteed);
    PrepareWriteOperation(txc, *QueuedBatchOwner);
}

void TNoTxWrite::Complete(const TActorContext& ctx) {
    if (QueuedBatchOwner) {
        return CompleteEnqueue(ctx);
    }

    const TWriteCompletionStats stats{ Self->Counters, StartTime, TransactionTime };
    ReleaseWriteBytesAndCount();
    if (FailedWrite) {
        return FailedWrite->DoComplete(ctx);
    }
    SendReplies(ctx);
    InstallCommittedPortions();
    FinishWrites(stats);
}

void TNoTxWrite::CompleteEnqueue(const TActorContext& ctx) {
    auto& operations = Self->GetOperationsManager();
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto op = operations.GetOperationVerified(TOperationWriteId(result.GetWriteMeta().GetWriteId()));
        YDB_LOG_VERIFY(op->GetBehaviour() == EOperationBehaviour::NoTxWrite);
        AddWriteReply(result, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID()));
        operations.SetOperationFinished(op->GetWriteId());
        if (op != QueuedBatchOwner) {
            operations.CommitTransactionOnComplete(*Self, 0, op->GetLockId());
        }
    }
    InstallUncommittedPortions(*QueuedBatchOwner);
    // Keep each request counted until publication so a stalled queue still limits new writes.
    Self->Counters.GetWritesMonitor()->OnFinishWrite(BytesReservedInOverloadManager, /*writesCount=*/0);

    const auto snapshot = *QueuedBatchOwner->GetNoTxCommitSnapshot();
    auto& controller = Self->GetProgressTxController();
    auto write = std::make_shared<TQueuedNoTxWrite>(*QueuedBatchOwner, std::move(PendingReplies), StartTime, TransactionTime);
    controller.QueueNoTxWrite(snapshot, write);
    // A fresh read after the reply must get a snapshot that includes this write.
    if (write->IsCommitGuaranteed() && !Self->WaitForPlanStep(snapshot.GetPlanStep(), ctx)) {
        write->SendPendingSuccessReplies(ctx, Self->Counters);
    }
    Self->EnqueueProgressTx(ctx);
}

void TNoTxWrite::FailOnUnavailableTable(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    for (auto& write : PortionsToInsert.MutableWriteResults()) {
        write.SetErrorMessage("Table is unavailable at the write commit snapshot", false);
    }
    FailedWrite = std::make_unique<TTxBlobsWritingFailed>(Self, std::move(PortionsToInsert), EWriteFailReason::NoTable);
    FailedWrite->DoExecute(txc, ctx);
}

void TNoTxWrite::InstallCommittedPortions() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    for (const auto& portion : PortionsToInsert.GetPortions()) {
        index.AppendPortion(portion.GetPortionInfoPtr());
    }
}

void TNoTxWrite::FinishOperation(const TWriteOperation& op) {
    Self->OperationsManager->CommitTransactionOnComplete(*Self, 0, op.GetLockId());
}

TQueuedNoTxWrite::TQueuedNoTxWrite(
    const TWriteOperation& owner, std::vector<TPendingWriteReply>&& replies, TInstant startTime, TDuration transactionTime)
    : OwnerId(owner.GetWriteId())
    , CommitGuaranteed(owner.GetCommitGuaranteed())
    , WritesCount(replies.size())
    , PendingReplies(std::move(replies))
    , StartTime(startTime)
    , TransactionTime(transactionTime)
{
}

void TQueuedNoTxWrite::SendPendingSuccessReplies(const TActorContext& ctx, const TCountersManager& counters) {
    if (PendingReplies.empty()) {
        return;
    }
    const TWriteCompletionStats stats{ counters, StartTime, TransactionTime };
    auto replies = std::exchange(PendingReplies, {});
    for (auto& reply : replies) {
        reply.Send(ctx);
        reply.Meta->OnStage(NEvWrite::EWriteStage::Replied);
        stats.RecordSuccess(*reply.Meta, EOperationBehaviour::NoTxWrite);
    }
}

void TQueuedNoTxWrite::Execute(TColumnShard& shard, const NOlap::TSnapshot& snapshot, NTabletFlatExecutor::TTransactionContext& txc) {
    const auto start = TInstant::Now();
    auto& operations = shard.GetOperationsManager();
    const auto owner = operations.GetOperationVerified(OwnerId);
    YDB_LOG_VERIFY(owner->GetNoTxCommitSnapshot() == snapshot);
    const auto lockId = owner->GetLockId();
    if (!shard.TablesManager.IsTableAvailableAt(owner->GetPathId().InternalPathId, snapshot)) {
        YDB_LOG_VERIFY(!PendingReplies.empty(), {"snapshot", snapshot}, {"ownerId", OwnerId});
        operations.AbortTransactionOnExecute(shard, /*txId=*/0, lockId, txc);
        Aborted = true;
        return;
    }
    operations.CommitTransactionOnExecute(shard, /*txId=*/0, lockId, txc, snapshot);
    shard.SnapshotOrdering.OnNoTxWriteCommitted(snapshot);
    TransactionTime = TInstant::Now() - start;
}

void TQueuedNoTxWrite::Complete(TColumnShard& shard, const TActorContext& ctx) {
    auto& operations = shard.GetOperationsManager();
    const auto owner = operations.GetOperationVerified(OwnerId);
    const auto lockId = owner->GetLockId();
    shard.Counters.GetWritesMonitor()->OnFinishWrite(/*dataSize=*/0, WritesCount);
    if (Aborted) {
        operations.AbortTransactionOnComplete(shard, /*txId=*/0, lockId);
        for (auto& reply : PendingReplies) {
            const auto status = NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
            const TString reason = "Table is unavailable at the write commit snapshot";
            TrackWriteFailed(*reply.Meta, "no_tx_write", ToString(status), reason);
            reply.Event = NEvents::TDataEvents::TEvWriteResult::BuildError(shard.TabletID(), reply.Meta->GetTxId(), status, reason);
            reply.Send(ctx);
            shard.Counters.GetCSCounters().OnFailedWriteResponse(EWriteFailReason::NoTable);
        }
        return;
    }

    operations.CommitTransactionOnComplete(shard, /*txId=*/0, lockId);
    SendPendingSuccessReplies(ctx, shard.Counters);
    shard.SetupCompaction({ owner->GetPathId().InternalPathId });
}

bool TTxBlobsWritingFailed::DoExecute(TTransactionContext& /*txc*/, const TActorContext& /* ctx */) {
    for (auto&& wResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        YDB_LOG_VERIFY(!writeMeta.HasLongTxId());
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->GetOperationsManager().SetOperationFinished(op->GetWriteId());

        const auto status = wResult.IsInternalError() ? NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR
                                                      : NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
        const bool noTx = op->GetBehaviour() == EOperationBehaviour::NoTxWrite;
        TrackWriteFailed(writeMeta, noTx ? "no_tx_write" : "tx_write", ToString(status), wResult.GetErrorMessage());
        auto ev = NEvents::TDataEvents::TEvWriteResult::BuildError(
            Self->TabletID(), op->GetErrorReplyTxId(writeMeta), status, wResult.GetErrorMessage());
        PendingReplies.emplace_back(std::move(ev), wResult.GetWriteMetaPtr());
    }
    return true;
}

void TTxBlobsWritingFailed::DoComplete(const TActorContext& ctx) {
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
