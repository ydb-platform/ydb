#include "manager.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/defs.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NColumnShard {

void TLockFeatures::SetTxId(const ui64 txId) {
    YDB_LOG_VERIFY(!TxId || TxId == txId,
        {"txId", txId},
        {"lockId", GetLockId()},
        {"txIdAssigned", TxId});
    TxId = txId;
}

bool TLockFeatures::TryProposeTransaction(const ui64 txId) {
    if (NeedsAborting()) {
        return false;
    }
    SetTxId(txId);
    return true;
}

bool TLockFeatures::IsTxIdAssigned() const {
    return TxId != 0;
}

ui64 TLockFeatures::GetTxId() const {
    YDB_LOG_VERIFY(IsTxIdAssigned(),
        {"lockId", GetLockId()});
    return TxId;
}

bool TLockFeatures::HasReadLockForTable(const TSchemeShardLocalPathId pathId) const {
    for (const auto& event : Events) {
        if (event->GetPathId().GetSchemeShardLocalPathId() == pathId) {
            return true;
        }
    }
    return false;
}

bool TOperationsManager::Load(NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    {
        auto rowset = db.Table<Schema::Operations>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const TOperationWriteId writeId = (TOperationWriteId)rowset.GetValue<Schema::Operations::WriteId>();
            const ui64 createdAtSec = rowset.GetValue<Schema::Operations::CreatedAt>();
            const ui64 lockId = rowset.GetValue<Schema::Operations::LockId>();
            const ui64 cookie = rowset.GetValueOrDefault<Schema::Operations::Cookie>(0);
            const TString metadata = rowset.GetValue<Schema::Operations::Metadata>();
            const EOperationStatus status = (EOperationStatus)rowset.GetValue<Schema::Operations::Status>();
            std::optional<ui32> granuleShardingVersionId;
            if (rowset.HaveValue<Schema::Operations::GranuleShardingVersionId>() &&
                rowset.GetValue<Schema::Operations::GranuleShardingVersionId>()) {
                granuleShardingVersionId = rowset.GetValue<Schema::Operations::GranuleShardingVersionId>();
            }

            NKikimrTxColumnShard::TInternalOperationData metaProto;
            Y_ABORT_UNLESS(metaProto.ParseFromString(metadata));

            auto operation = std::make_shared<TWriteOperation>(TUnifiedPathId{}, writeId, lockId, cookie, status,
                TInstant::Seconds(createdAtSec), granuleShardingVersionId, NEvWrite::EModificationType::Upsert, metaProto.GetIsBulk());
            operation->FromProto(metaProto);
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                {"event", "register_operation_on_load"},
                {"operationId", operation->GetWriteId()});
            YDB_LOG_VERIFY(operation->GetStatus() != EOperationStatus::Draft);
            YDB_LOG_VERIFY(Operations.emplace(operation->GetWriteId(), operation).second);
            RegisterInsertWriteIds(*operation);

            auto& lock = GetOrCreateLock(lockId, 0);
            lock.AddWriteOperation(operation);
            // all the operations are finished at the moment of transaction proposal (or later)
            lock.OnWriteOperationFinished();
            LastWriteId = std::max(LastWriteId, operation->GetWriteId());
            // New NoTx writes can arrive while startup is still aborting queued writes.
            if (lockId < FirstDistributedTxId) {
                LastNoTxLockId = std::max(LastNoTxLockId, lockId);
            }
            if (!rowset.Next()) {
                return false;
            }
        }
    }
    {
        auto rowset = db.Table<Schema::OperationTxIds>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const ui64 lockId = rowset.GetValue<Schema::OperationTxIds::LockId>();
            const ui64 txId = rowset.GetValue<Schema::OperationTxIds::TxId>();

            auto& lock = GetOrCreateLock(lockId, 0);

            YDB_LOG_VERIFY(lock.TryProposeTransaction(txId),
                {"lockId", lockId},
                {"txId", txId});
            // we cannot persist the lock state reliably and cheaply enough,
            // so if the shard restarted/crashed/whatever, we assume the lock is broken
            lock.SetBroken();
            YDB_LOG_VERIFY(Tx2Lock.emplace(txId, lockId).second);
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    return true;
}

std::vector<NOlap::TPortionAddress> TOperationsManager::GetUncommittedPortionAddresses() const {
    std::vector<NOlap::TPortionAddress> result;
    for (const auto& [_, operation] : Operations) {
        for (const ui64 portionId : operation->GetPortionIds()) {
            result.emplace_back(operation->GetPathId().InternalPathId, portionId);
        }
    }
    return result;
}

std::vector<ui64> TOperationsManager::GetLockIdsOfNotProposedTransactions() const {
    std::vector<ui64> result;
    for (const auto& [lockId, lock] : LockFeatures) {
        if (!lock.IsTxIdAssigned()) {
            result.push_back(lockId);
        }
    }
    return result;
}

bool TOperationsManager::HasWriteOperations(const TInternalPathId pathId) const {
    for (const auto& [_, operation] : Operations) {
        if (operation->GetPathId().InternalPathId == pathId) {
            return true;
        }
    }
    return false;
}

void TOperationsManager::NotifyWhenWritesBeforeSchemaFinish(
    const TColumnShard& owner, TActorId subscriber, TInternalPathId pathId, ui64 schemaVersion) {
    THashSet<TOperationWriteId> pending;
    for (const auto& [writeId, operation] : Operations) {
        if (operation->GetPathId().InternalPathId == pathId && operation->GetSchemaVersion() < schemaVersion) {
            pending.insert(writeId);
        }
    }

    if (pending.empty()) {
        TActivationContext::AsActorContext().Send(
            subscriber, new TEvPrivate::TEvColumnConstraintWritesDrained(owner.GetSnapshotOrdering().GetMaxCommittedNoTxSnapshot()));
    } else {
        Y_ABORT_UNLESS(WriteCompletionSubscribers.emplace(subscriber, std::move(pending)).second);
    }
}

void TOperationsManager::BreakConflictingTxs(const TLockFeatures& lock) {
    for (auto&& lockIdToBreak : lock.GetBreakOnCommit()) {
        if (auto lockToBreak = GetLockOptional(lockIdToBreak)) {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                {"brokenLockId", lockIdToBreak});
            if (!lockToBreak->IsBroken()) {
                lockToBreak->SetBroken();
            }
        }
    }
    for (auto&& lockIdToNotify : lock.GetNotifyOnCommit()) {
        if (auto lockToNotify = GetLockOptional(lockIdToNotify)) {
            lockToNotify->NotifyAboutCommit(lock.GetLockId());
        }
    }
}

void TOperationsManager::BreakConflictingTxs(const ui64 lockId) {
    auto& lock = GetLockVerified(lockId);
    BreakConflictingTxs(lock);
}

void TOperationsManager::BreakReadLocksForTable(const TSchemeShardLocalPathId pathId) {
    for (auto& [_, lock] : LockFeatures) {
        if (!lock.IsBroken() && !lock.IsAborting() && lock.HasReadLockForTable(pathId)) {
            lock.SetBroken();
        }
    }
}

void TOperationsManager::BreakUnplannedLocksForTable(TColumnShard& owner, const TSchemeShardLocalPathId pathId) {
    for (auto& [lockId, lock] : LockFeatures) {
        // An abort is already cleaning up this lock.
        if (lock.IsAborting()) {
            continue;
        }
        bool matches = lock.HasReadLockForTable(pathId);
        for (const auto& operation : lock.GetWriteOperations()) {
            matches |= operation->GetPathId().GetSchemeShardLocalPathId() == pathId;
        }
        if (!matches) {
            continue;
        }

        if (lock.IsTxIdAssigned()) {
            auto op = owner.GetProgressTxController().GetTxOperator(lock.GetTxId(), ETxOperatorStatus::Any, /*optional=*/true);
            if (op && op->IsPlanned()) {
                continue;
            }
            // Keep prepared participants: a plan may still arrive, and distributed commit
            // must propagate the broken lock to the other participants.
        }
        // Do not abort the lock: erasing it would let a later write with the same lock id
        // create a fresh unbroken lock and commit without the writes made before the move.
        lock.SetBroken();
    }
}

void TOperationsManager::CommitTransactionOnExecute(
    TColumnShard& owner, ui64 txId, ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc, const NOlap::TSnapshot& snapshot) {
    auto& lock = GetLockVerified(lockId);
    YDB_LOG_VERIFY(txId ? GetLockForTxVerified(txId) == lockId : !lock.IsTxIdAssigned());
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
        {"commitTxId", txId},
        {"commitLockId", lock.GetLockId()});
    TVector<TWriteOperation::TPtr> commited;
    for (auto&& opPtr : lock.GetWriteOperations()) {
        opPtr->CommitOnExecute(owner, txc, snapshot);
        commited.emplace_back(opPtr);
    }

    BreakConflictingTxs(lock);

    OnTransactionFinishOnExecute(commited, lock, txId, txc);
}

void TOperationsManager::CommitTransactionOnComplete(TColumnShard& owner, const ui64 txId, const ui64 lockId) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
        {"commitTxId", txId},
        {"commitLockId", lockId});

    auto& lock = GetLockVerified(lockId);

    TVector<TWriteOperation::TPtr> commited;
    for (auto&& opPtr : lock.GetWriteOperations()) {
        opPtr->CommitOnComplete(owner);
        commited.emplace_back(opPtr);
    }
    OnTransactionFinishOnComplete(owner, commited, lock, txId);
}

void TOperationsManager::AbortTransactionOnExecute(
    TColumnShard& owner, const ui64 txId, const ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc) {
    auto& lock = GetLockVerified(lockId);
    lock.SetNeedsAborting();
    lock.SetAborting();
    DoAbortTransactionOnExecute(owner, txId, lockId, txc);
}

void TOperationsManager::DoAbortTransactionOnExecute(
    TColumnShard& owner, const ui64 txId, const ui64 lockId, NTabletFlatExecutor::TTransactionContext& txc) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
        {"txId", txId},
        {"lockId", lockId});

    auto& lock = GetLockVerified(lockId);
    lock.SetAborted(txId);

    TVector<TWriteOperation::TPtr> aborted;
    for (auto&& opPtr : lock.GetWriteOperations()) {
        opPtr->AbortOnExecute(owner, txc);
        aborted.emplace_back(opPtr);
    }

    OnTransactionFinishOnExecute(aborted, lock, txId, txc);
}

void TOperationsManager::AbortTransactionOnComplete(TColumnShard& owner, const ui64 txId, const ui64 lockId) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
        {"txId", txId},
        {"lockId", lockId});

    auto& lock = GetLockVerified(lockId);
    YDB_LOG_VERIFY(lock.IsAborted(),
        {"lockId", lockId},
        {"txId", txId});

    TVector<TWriteOperation::TPtr> aborted;
    for (auto&& opPtr : lock.GetWriteOperations()) {
        opPtr->AbortOnComplete(owner);
        aborted.emplace_back(opPtr);
    }

    OnTransactionFinishOnComplete(owner, aborted, lock, txId);
}

void TOperationsManager::OnTransactionFinishOnExecute(const TVector<TWriteOperation::TPtr>& operations, const TLockFeatures& lock,
    const ui64 txId, NTabletFlatExecutor::TTransactionContext& txc) {
    for (auto&& op : operations) {
        RemoveOperationOnExecute(op, txc);
    }
    if (txId != 0) {
        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::OperationTxIds>().Key(txId, lock.GetLockId()).Delete();
    }
}

void TOperationsManager::OnTransactionFinishOnComplete(
    const TColumnShard& owner, const TVector<TWriteOperation::TPtr>& operations, const TLockFeatures& lock, const ui64 txId) {
    {
        lock.RemoveInteractions(InteractionsContext);
        LockFeatures.erase(lock.GetLockId());
    }
    if (txId != 0) {
        Tx2Lock.erase(txId);
    }
    for (auto&& op : operations) {
        RemoveOperationOnComplete(owner, op);
    }
}

void TOperationsManager::RemoveOperationOnExecute(const TWriteOperation::TPtr& op, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::Operations>().Key((ui64)op->GetWriteId()).Delete();
}

void TOperationsManager::RemoveOperationOnComplete(const TColumnShard& owner, const TWriteOperation::TPtr& op) {
    for (auto&& i : op->GetInsertWriteIds()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "remove_write_id_to_operation_id"},
            {"writeId", i},
            {"operationId", op->GetWriteId()});
        YDB_LOG_VERIFY(InsertWriteIdToOpWriteId.erase(i));
    }
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
        {"event", "remove_operation"},
        {"operationId", op->GetWriteId()});
    Operations.erase(op->GetWriteId());

    for (auto it = WriteCompletionSubscribers.begin(); it != WriteCompletionSubscribers.end();) {
        if (it->second.erase(op->GetWriteId()) && it->second.empty()) {
            TActivationContext::AsActorContext().Send(
                it->first, new TEvPrivate::TEvColumnConstraintWritesDrained(owner.GetSnapshotOrdering().GetMaxCommittedNoTxSnapshot()));
            WriteCompletionSubscribers.erase(it++);
        } else {
            ++it;
        }
    }
}

ui64 TOperationsManager::AllocateNoTxLockId() {
    YDB_LOG_ENSURE(LastNoTxLockId < FirstDistributedTxId - 1, {"lastNoTxLockId", LastNoTxLockId});
    return ++LastNoTxLockId;
}

TOperationWriteId TOperationsManager::BuildNextOperationWriteId() {
    return ++LastWriteId;
}

std::optional<ui64> TOperationsManager::GetLockForTx(const ui64 txId) const {
    auto lockIt = Tx2Lock.find(txId);
    if (lockIt != Tx2Lock.end()) {
        return lockIt->second;
    }
    return std::nullopt;
}

void TOperationsManager::LinkTransactionOnExecute(TLockFeatures& lock, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::OperationTxIds>().Key(lock.GetTxId(), lock.GetLockId()).Update();
    Tx2Lock[lock.GetTxId()] = lock.GetLockId();
}

void TOperationsManager::LinkTransactionOnComplete(const ui64 /*lockId*/, const ui64 /*txId*/) {
}

TWriteOperation::TPtr TOperationsManager::CreateWriteOperation(const TUnifiedPathId& pathId, const ui64 lockId, const ui64 cookie,
    const std::optional<ui32> granuleShardingVersionId, const NEvWrite::EModificationType mType, const bool isBulk) {
    auto writeId = BuildNextOperationWriteId();
    auto operation = std::make_shared<TWriteOperation>(
        pathId, writeId, lockId, cookie, EOperationStatus::Draft, AppData()->TimeProvider->Now(), granuleShardingVersionId, mType, isBulk);
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
        {"event", "register_operation"},
        {"operationId", operation->GetWriteId()},
        {"last", LastWriteId});
    YDB_LOG_VERIFY(Operations.emplace(operation->GetWriteId(), operation).second);
    GetLockVerified(operation->GetLockId()).AddWriteOperation(operation);
    return operation;
}

void TOperationsManager::PrepareAndPersistOperation(NTabletFlatExecutor::TTransactionContext& txc, TWriteOperation& owner,
    const std::vector<TInsertWriteId>& insertWriteIds, const std::vector<ui64>& portionIds) {
    owner.PrepareAndPersist(txc, insertWriteIds, portionIds);
    RegisterInsertWriteIds(owner);
}

void TOperationsManager::RegisterInsertWriteIds(const TWriteOperation& owner) {
    for (const auto insertWriteId : owner.GetInsertWriteIds()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_WRITE, "",
            {"event", "add_write_id_to_operation_id"},
            {"writeId", insertWriteId},
            {"operationId", owner.GetWriteId()});
        InsertWriteIdToOpWriteId.emplace(insertWriteId, owner.GetWriteId());
    }
}

TConclusion<EOperationBehaviour> TOperationsManager::GetBehaviour(const NEvents::TDataEvents::TEvWrite& evWrite) {
    for (const auto& op : evWrite.Record.GetOperations()) {
        if (op.HasWriteSeqNum() && op.GetWriteSeqNum().GetWriteSeqNum() != 0) {
            return TConclusionStatus::Fail("WriteSeqNum is not supported by ColumnShard");
        }
    }

    if (evWrite.Record.HasLocks() && evWrite.Record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Rollback) {
        //FIXME #23784
        // YDB_LOG_VERIFY_DEBUG(!evWrite.Record.HasTxId(),
        //     {"txId", evWrite.Record.GetTxId()});
        // if (evWrite.Record.HasTxId()) {
        //     return TConclusionStatus::Fail("Rollback TEvWrite shouldn't have TxId");
        // }

        YDB_LOG_VERIFY_DEBUG(evWrite.Record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            {"txMode", evWrite.Record.GetTxMode()});
        if (evWrite.Record.GetTxMode() != NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
            return TConclusionStatus::Fail("Rollback TEvWrite should be Immediate");
        }

        return EOperationBehaviour::AbortWriteLock;
    }

    if (evWrite.Record.HasTxId() && evWrite.Record.HasLocks()) {
        if (evWrite.Record.GetLocks().GetLocks().size() < 1) {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                {"proto", evWrite.Record.DebugString()},
                {"event", "undefined behaviour"});
            return TConclusionStatus::Fail("no locks in case tx/locks");
        }
        auto& baseLock = evWrite.Record.GetLocks().GetLocks()[0];
        for (auto&& i : evWrite.Record.GetLocks().GetLocks()) {
            if (i.GetLockId() != baseLock.GetLockId()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                    {"proto", evWrite.Record.DebugString()},
                    {"event", "undefined behaviour"});
                return TConclusionStatus::Fail("different lock ids in operation");
            }
            if (i.GetGeneration() != baseLock.GetGeneration()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                    {"proto", evWrite.Record.DebugString()},
                    {"event", "undefined behaviour"});
                return TConclusionStatus::Fail("different lock generations in operation");
            }
            if (i.GetCounter() != baseLock.GetCounter()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
                    {"proto", evWrite.Record.DebugString()},
                    {"event", "undefined behaviour"});
                return TConclusionStatus::Fail("different lock generation counters in operation");
            }
        }
        if (evWrite.Record.GetLocks().GetOp() == NKikimrDataEvents::TKqpLocks::Commit) {
            return EOperationBehaviour::CommitWriteLock;
        }
    }

    if (evWrite.Record.HasLockTxId() && evWrite.Record.HasLockNodeId()) {
        if (evWrite.Record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
            return EOperationBehaviour::WriteWithLock;
        }

        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
            {"proto", evWrite.Record.DebugString()},
            {"event", "undefined behaviour"});
        return TConclusionStatus::Fail("mode not IMMEDIATE for LockTxId + LockNodeId");
    }

    if (!evWrite.Record.HasLockTxId() && !evWrite.Record.HasLockNodeId() &&
        evWrite.Record.GetTxMode() == NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE) {
        return EOperationBehaviour::NoTxWrite;
    }

    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
        {"proto", evWrite.Record.DebugString()},
        {"event", "undefined behaviour"});
    return TConclusionStatus::Fail("undefined request for detect tx type");
}

TOperationsManager::TOperationsManager() {
}

void TOperationsManager::AddEventForLock(ui64 lockId, const std::shared_ptr<NOlap::NTxInteractions::ITxEventWriter>& writer) {
    YDB_LOG_VERIFY(writer);
    auto& txLock = GetLockVerified(lockId);
    for (const auto& [commitLockId, breakLockIds] : writer->GetConflicts(lockId, InteractionsContext)) {
        // if commitLockId not found, it means the conflicting tx is already committed or aborted
        if (GetLockOptional(commitLockId)) {
            GetLockVerified(commitLockId).AddBreakOnCommit(breakLockIds);
        }
        // if the conflicting tx is already committed, we cannot commit the given tx, so break its lock
        if (txLock.IsCommitted(commitLockId)) {
            txLock.SetBroken();
        }
    }
    if (auto txEvent = writer->BuildEvent()) {
        NOlap::NTxInteractions::TTxEventContainer container(lockId, txEvent);
        container.AddToInteraction(InteractionsContext);
        txLock.AddTxEvent(std::move(container));
    }
}

void TOperationsManager::SetOperationFinished(const TOperationWriteId writeId) {
    auto operation = GetOperationVerified(writeId);
    auto& lock = GetLockVerified(operation->GetLockId());
    lock.OnWriteOperationFinished();
}

}   // namespace NKikimr::NColumnShard
