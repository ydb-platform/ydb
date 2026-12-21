#include "tx_blobs_written.h"

#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/common/statistics.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
<<<<<<< HEAD
#include <ydb/core/tx/columnshard/engines/portions/constructor_portion.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
=======
#include <ydb/core/tx/columnshard/tracing/write_orbit.h>
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
#include <ydb/core/tx/columnshard/transactions/locks/write.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#include <utility>

namespace NKikimr::NColumnShard {

<<<<<<< HEAD
LWTRACE_USING(YDB_CS);

bool TTxBlobsWritingFinished::DoExecute(TTransactionContext& txc, const TActorContext&) {
=======
namespace {

void RecordNoTxCommit(TSnapshotOrdering& ordering, const NOlap::TSnapshot& snapshot, NTabletFlatExecutor::TTransactionContext& txc) {
    if (ordering.AdvanceNoTxCommitSnapshot(snapshot)) {
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveMaxCommittedNoTxSnapshot(db, snapshot);
    }
}

}   // namespace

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

void TWriteReplies::Send(const TCountersManager& counters, EOperationBehaviour behaviour, const TActorContext& ctx) {
    const TWriteCompletionStats stats{ counters, StartTime, TransactionTime };
    for (auto& reply : Replies) {
        reply.Send(ctx);
        reply.Meta->OnStage(NEvWrite::EWriteStage::Replied);
        stats.RecordSuccess(*reply.Meta, behaviour);
    }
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
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    TInstant startTransactionTime = TInstant::Now();
    TMemoryProfileGuard mpg("TTxBlobsWritingFinished::Execute");
    txc.DB.NoMoreReadsForTx();
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"txState", "execute"});
    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "start_execute"});
<<<<<<< HEAD
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    const auto minReadSnapshot = Self->GetMinSnapshotForNewReads();

    for (auto&& writeResult : Pack.GetWriteResults()) {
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
    auto& granule = index.MutableGranuleVerified(Pack.GetPathId());
    const ui64 firstPKColumnId = Self->TablesManager.GetIndexInfo(*CommitSnapshot).GetPKFirstColumnId();
    for (auto&& portion : Pack.MutablePortions()) {
        AFL_VERIFY(portion.GetPortionInfoConstructor()->GetPortionConstructor().GetType() == NOlap::EPortionType::Written);
        auto* constructor =
            static_cast<NOlap::TWrittenPortionInfoConstructor*>(&portion.GetPortionInfoConstructor()->MutablePortionConstructor());
        constructor->SetInsertWriteId(granule.BuildNextInsertWriteId());
        InsertWriteIds.emplace_back(constructor->GetInsertWriteIdVerified());
        portion.Finalize(Self, txc);
        if (PackBehaviour == EOperationBehaviour::NoTxWrite) {
            granule.CommitImmediateOnExecute(txc, *CommitSnapshot, portion.GetPortionInfo(), firstPKColumnId);
        } else {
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
            op->OnWriteFinish(txc, {}, true);
        } else {
            op->OnWriteFinish(txc, InsertWriteIds, false);
            Self->OperationsManager->LinkInsertWriteIdToOperationWriteId(InsertWriteIds, op->GetWriteId());
        }
        if (op->GetBehaviour() == EOperationBehaviour::NoTxWrite) {
            LWPROBE(EvWriteResult, Self->TabletID(), writeMeta.GetSource().ToString(), 0, op->GetCookie(), "no_tx_write", true, "");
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
            LWPROBE(EvWriteResult, Self->TabletID(), writeMeta.GetSource().ToString(), 0, op->GetCookie(), "tx_write", true, "");
            auto ev = NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID(), op->GetLockId(), lock);
            AddTableAccessStatsToTxStats(*ev->Record.MutableTxStats(), writeMeta.GetPathId().SchemeShardLocalPathId.GetRawValue(),
                writeResult.GetRecordsCount(), writeResult.GetDataSize(), op->GetModificationType(), Self->TabletID());
            Results.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());
        }
    }
=======
    DoExecute(txc, ctx);
    if (FailedWrite) {
        return;
    }
    NOlap::TDbWrapper db(txc.DB, nullptr);
    Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().GetDataStats()->PersistEssentials(db);
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    TransactionTime = TInstant::Now() - startTransactionTime;
}

TWriteOperation::TPtr TWriteBase::GetFirstWriteOperation() const {
    const auto& first = PortionsToInsert.GetWriteResults().front();
    return Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(first.GetWriteMeta().GetWriteId()));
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
    Self->OperationsManager->AddEventForLock(op.GetLockId(), event);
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

void TWriteBase::FinishWrites() {
    std::set<TInternalPathId> pathIds;
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = result.GetWriteMeta();
        if (!result.GetNoDataToWrite()) {
            pathIds.emplace(writeMeta.GetPathId().InternalPathId);
        }
<<<<<<< HEAD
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
        LWPROBE(TxBlobsWritingFinished, Self->TabletID(), TransactionTime, TInstant::Now() - startCompleteTime, TInstant::Now() - StartTime,
            now - writeMeta.GetWriteStartInstant());
=======
        const auto op = Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(writeMeta.GetWriteId()));
        FinishOperation(*op);
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    }
    Self->SetupCompaction(pathIds);
    TDuration completeTime = TInstant::Now() - startCompleteTime;
    LWPROBE(TxBlobsWritingFinished, Self->TabletID(), TransactionTime, completeTime, TInstant::Now() - StartTime, TDuration::Zero());
}

void TWriteWithLock::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_ENSURE(Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), Self->GetMinSnapshotForNewReads()),
        {"pathId", PortionsToInsert.GetPathId()});
    const auto& first = PortionsToInsert.GetWriteResults().front();
    const auto operationId = first.GetWriteMeta().GetWriteId();
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        YDB_LOG_VERIFY(result.GetWriteMeta().GetWriteId() == operationId,
            {"packOperationId", operationId}, {"operationId", result.GetWriteMeta().GetWriteId()});
    }

    const auto op = GetFirstWriteOperation();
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
    ReleaseWriteBytesAndCount();
    InstallUncommittedPortions(*GetFirstWriteOperation());
    FinishWrites();

    TWriteReplies replies{ std::move(PendingReplies), StartTime, TransactionTime };
    replies.Send(Self->Counters, EOperationBehaviour::WriteWithLock, ctx);
}

void TWriteWithLock::FinishOperation(const TWriteOperation& op) {
    Self->GetOperationsManager().SetOperationFinished(op.GetWriteId());
    Self->MaybeAbortTransaction(op.GetLockId());
}

void TNoTxWrite::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    if (!PortionsToInsert.GetPortions().empty()) {
        auto& controller = Self->GetProgressTxController();
        CommitSnapshot = Self->SnapshotOrdering.GetSnapshotForNoTxWrite(controller);
        if (!Self->TablesManager.IsTableAvailableAt(PortionsToInsert.GetPathId(), CommitSnapshot)) {
            return FailOnUnavailableTable(txc, ctx);
        }
        // The write buffer groups requests by modification type, so the first result represents the whole batch.
        const auto modificationType = PortionsToInsert.GetWriteResults().front().GetWriteMeta().GetModificationType();
        if (controller.MustQueueNoTxWrite(CommitSnapshot, modificationType)) {
            return PrepareForQueue(txc);
        }

        auto& granule = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().MutableGranuleVerified(PortionsToInsert.GetPathId());
        for (auto& portion : PortionsToInsert.MutablePortions()) {
            portion.Finalize(Self, txc);
            granule.CommitImmediateOnExecute(txc, CommitSnapshot, portion.GetPortionInfo());
        }
        RecordNoTxCommit(Self->SnapshotOrdering, CommitSnapshot, txc);
    }

    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto op = Self->GetOperationsManager().GetOperationVerified(TOperationWriteId(result.GetWriteMeta().GetWriteId()));
        YDB_LOG_VERIFY(op->GetBehaviour() == EOperationBehaviour::NoTxWrite);
        op->PrepareImmediate();
        AddWriteReply(result, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID()));

        if (RecordWriteForReadLocks(result, *op)) {
            Self->OperationsManager->BreakConflictingTxs(op->GetLockId());
        }
    }
}

void TNoTxWrite::PrepareForQueue(NTabletFlatExecutor::TTransactionContext& txc) {
    Self->GetProgressTxController().ReserveNoTxSnapshot(CommitSnapshot);
    QueuedForCommit = true;
    // The write buffer merges data from multiple NoTx operations into one or more portions. Use the first operation to commit them all.
    PrepareWriteOperation(txc, *GetFirstWriteOperation());
}

void TNoTxWrite::Complete(const TActorContext& ctx) {
    if (FailedWrite) {
        ReleaseWriteBytesAndCount();
        return FailedWrite->DoComplete(ctx);
    }
    if (QueuedForCommit) {
        return CompleteEnqueue(ctx);
    }

    InstallCommittedPortions();
    FinishWrites();

    TWriteReplies replies{ std::move(PendingReplies), StartTime, TransactionTime };
    // A fresh read after success must include the step at which this write committed.
    if (!CommitSnapshot.IsZero()) {
        Self->Counters.GetTabletCounters()->OnNoTxCommittedImmediately(replies.GetCount());
        if (Self->WaitForPlanStep(CommitSnapshot.GetPlanStep(), ctx)) {
            Self->Counters.GetWritesMonitor()->OnFinishWrite(BytesReservedInOverloadManager, /*writesCount=*/0);
            Self->GetProgressTxController().DelayNoTxReplies(CommitSnapshot.GetPlanStep(), std::move(replies));
            return;
        }
    }
    ReleaseWriteBytesAndCount();
    replies.Send(Self->Counters, EOperationBehaviour::NoTxWrite, ctx);
}

void TNoTxWrite::CompleteEnqueue(const TActorContext& ctx) {
    const auto owner = GetFirstWriteOperation();
    auto& operations = Self->GetOperationsManager();
    for (const auto& result : PortionsToInsert.GetWriteResults()) {
        const auto op = operations.GetOperationVerified(TOperationWriteId(result.GetWriteMeta().GetWriteId()));
        YDB_LOG_VERIFY(op->GetBehaviour() == EOperationBehaviour::NoTxWrite);
        AddWriteReply(result, *op, NEvents::TDataEvents::TEvWriteResult::BuildCompleted(Self->TabletID()));
        operations.SetOperationFinished(op->GetWriteId());
        if (op != owner) {
            operations.CommitTransactionOnComplete(*Self, 0, op->GetLockId());
        }
    }
    InstallUncommittedPortions(*owner);
    // Keep each request counted until publication so a stalled queue still limits new writes.
    Self->Counters.GetWritesMonitor()->OnFinishWrite(BytesReservedInOverloadManager, /*writesCount=*/0);

    Self->Counters.GetTabletCounters()->OnNoTxEnqueued();
    auto write = std::make_shared<TQueuedNoTxWrite>(owner->GetWriteId(), std::move(PendingReplies), StartTime);
    Self->GetProgressTxController().QueueNoTxWrite(CommitSnapshot, std::move(write));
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

TQueuedNoTxWrite::TQueuedNoTxWrite(TOperationWriteId ownerId, std::vector<TPendingWriteReply>&& replies, TInstant startTime)
    : OwnerId(ownerId)
    , PendingReplies(std::move(replies))
    , StartTime(startTime)
{
}

void TQueuedNoTxWrite::Execute(TColumnShard& shard, const NOlap::TSnapshot& snapshot, NTabletFlatExecutor::TTransactionContext& txc) {
    const auto start = TInstant::Now();
    auto& operations = shard.GetOperationsManager();
    const auto owner = operations.GetOperationVerified(OwnerId);
    const auto lockId = owner->GetLockId();
    if (!shard.TablesManager.IsTableAvailableAt(owner->GetPathId().InternalPathId, snapshot)) {
        operations.AbortTransactionOnExecute(shard, /*txId=*/0, lockId, txc);
        Aborted = true;
        return;
    }
    operations.CommitTransactionOnExecute(shard, /*txId=*/0, lockId, txc, snapshot);
    RecordNoTxCommit(shard.SnapshotOrdering, snapshot, txc);
    TransactionTime = TInstant::Now() - start;
}

void TQueuedNoTxWrite::Complete(TColumnShard& shard, const TActorContext& ctx) {
    auto& operations = shard.GetOperationsManager();
    const auto owner = operations.GetOperationVerified(OwnerId);
    const auto lockId = owner->GetLockId();
    shard.Counters.GetTabletCounters()->OnQueuedNoTxFinished(PendingReplies.size(), ctx.Monotonic() - EnqueuedAt, Aborted);
    shard.Counters.GetWritesMonitor()->OnFinishWrite(/*dataSize=*/0, PendingReplies.size());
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
    TWriteReplies replies{ std::move(PendingReplies), StartTime, TransactionTime };
    replies.Send(shard.Counters, EOperationBehaviour::NoTxWrite, ctx);
    shard.SetupCompaction({ owner->GetPathId().InternalPathId });
}

bool TTxBlobsWritingFailed::DoExecute(TTransactionContext& /*txc*/, const TActorContext& /* ctx */) {
    for (auto&& wResult : PortionsToInsert.GetWriteResults()) {
        const auto& writeMeta = wResult.GetWriteMeta();
        writeMeta.OnStage(NEvWrite::EWriteStage::Replied);
        AFL_VERIFY(!writeMeta.HasLongTxId());
        auto op = Self->GetOperationsManager().GetOperationVerified((TOperationWriteId)writeMeta.GetWriteId());
        Self->GetOperationsManager().SetOperationFinished(op->GetWriteId());

<<<<<<< HEAD
        LWPROBE(
            EvWriteResult, Self->TabletID(), writeMeta.GetSource().ToString(), 0, op->GetCookie(), "tx_write", false, wResult.GetErrorMessage());
        auto ev = NEvents::TDataEvents::TEvWriteResult::BuildError(Self->TabletID(), op->GetLockId(),
            wResult.IsInternalError() ? NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR
                                      : NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST, wResult.GetErrorMessage());
        Results.emplace_back(std::move(ev), writeMeta.GetSource(), op->GetCookie());
=======
        const auto status = wResult.IsInternalError() ? NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR
                                                      : NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
        const bool noTx = op->GetBehaviour() == EOperationBehaviour::NoTxWrite;
        TrackWriteFailed(writeMeta, noTx ? "no_tx_write" : "tx_write", ToString(status), wResult.GetErrorMessage());
        auto ev = NEvents::TDataEvents::TEvWriteResult::BuildError(
            Self->TabletID(), op->GetErrorReplyTxId(writeMeta), status, wResult.GetErrorMessage());
        PendingReplies.emplace_back(std::move(ev), wResult.GetWriteMetaPtr());
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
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
