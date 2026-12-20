#include "datashard_write_operation.h"
#include "datashard_pipeline.h"
#include "setup_sys_locks.h"
#include "datashard_locks_db.h"
#include "datashard_user_db.h"
#include "datashard_kqp.h"
#include "datashard_integrity_trails.h"

#include <ydb/core/engine/mkql_engine_flat_host.h>
#include <ydb/library/aclib/user_context.h>

namespace NKikimr {
namespace NDataShard {

// Adds optional Count/Rows/Bytes fields of src on top of dst (both absent in dst stay absent).
template <typename T>
static void MergeOpStats(T& dst, const T& src) {
    if (src.HasCount()) {
        dst.SetCount(src.GetCount() + (dst.HasCount() ? dst.GetCount() : 0));
    }
    if (src.HasRows()) {
        dst.SetRows(src.GetRows() + (dst.HasRows() ? dst.GetRows() : 0));
    }
    if (src.HasBytes()) {
        dst.SetBytes(src.GetBytes() + (dst.HasBytes() ? dst.GetBytes() : 0));
    }
}

// Adds the statistics of already applied (duplicate) operations on top of the fresh
// statistics of the newly applied operations: the writer never saw the replies of the
// lost deliveries, so the reply of a partially duplicate batch must report the sum.
// PerShardStats of the lost delivery are not merged: FillExecutionStats is invoked on
// the reply before it is sent and clears PerShardStats, filling in only the current
// shard, so merged entries would never reach the writer anyway.
static void MergeDuplicateTxStats(NKikimrQueryStats::TTxStats& dst, const NKikimrQueryStats::TTxStats& src) {
    Y_ENSURE(src.TableAccessStatsSize() <= 1);
    if (src.TableAccessStatsSize() == 1) {
        const auto& srcTable = src.GetTableAccessStats(0);
        auto* dstTable = dst.MutableTableAccessStats(0);
        if (srcTable.HasSelectRow()) {
            MergeOpStats(*dstTable->MutableSelectRow(), srcTable.GetSelectRow());
        }
        if (srcTable.HasSelectRange()) {
            MergeOpStats(*dstTable->MutableSelectRange(), srcTable.GetSelectRange());
        }
        if (srcTable.HasUpdateRow()) {
            MergeOpStats(*dstTable->MutableUpdateRow(), srcTable.GetUpdateRow());
        }
        if (srcTable.HasEraseRow()) {
            MergeOpStats(*dstTable->MutableEraseRow(), srcTable.GetEraseRow());
        }
        if (srcTable.HasAffectedRows()) {
            dstTable->SetAffectedRows(srcTable.GetAffectedRows() + (dstTable->HasAffectedRows() ? dstTable->GetAffectedRows() : 0));
        }
    }

    if (src.HasLocksBrokenAsBreaker()) {
        dst.SetLocksBrokenAsBreaker(src.GetLocksBrokenAsBreaker() + (dst.HasLocksBrokenAsBreaker() ? dst.GetLocksBrokenAsBreaker() : 0));
    }
    if (src.HasLocksBrokenAsVictim()) {
        dst.SetLocksBrokenAsVictim(src.GetLocksBrokenAsVictim() + (dst.HasLocksBrokenAsVictim() ? dst.GetLocksBrokenAsVictim() : 0));
    }
    for (ui64 id : src.GetBreakerQuerySpanIds()) {
        dst.AddBreakerQuerySpanIds(id);
    }
    for (ui64 id : src.GetDeferredBreakerQuerySpanIds()) {
        dst.AddDeferredBreakerQuerySpanIds(id);
    }
    for (ui32 id : src.GetDeferredBreakerNodeIds()) {
        dst.AddDeferredBreakerNodeIds(id);
    }
}

class TExecuteWriteUnit : public TExecutionUnit {
public:
    TExecuteWriteUnit(TDataShard& self, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::ExecuteWrite, true, self, pipeline)
    {
    }

    ~TExecuteWriteUnit()
    {
    }

    bool IsReadyToExecute(TOperation::TPtr op) const override {
        TWriteOperation* writeOp = TWriteOperation::CastWriteOperation(op);

        if (writeOp->GetWriteResult() || op->HasResultSentFlag() || op->IsImmediate() && WillRejectDataTx(op)) {
            return true;
        }

        if (op->HasWaitingForGlobalTxIdFlag()) {
            return false;
        }

        if (DataShard.IsStopping()) {
            // Avoid doing any new work when datashard is stopping
            return false;
        }

        return !op->HasRuntimeConflicts();
    }

    void FillDeferredBreakerInfo(ui64 lockTxId, NKikimrQueryStats::TTxStats* txStats) {
        auto lockInfo = DataShard.SysLocksTable().GetRawLock(lockTxId);
        if (!lockInfo || !lockInfo->GetBreakVersion()) {
            return;
        }
        if (lockInfo->GetBreakerQuerySpanId() && !lockInfo->IsBreakerConsumed()) {
            txStats->AddDeferredBreakerQuerySpanIds(lockInfo->GetBreakerQuerySpanId());
            txStats->AddDeferredBreakerNodeIds(lockInfo->GetBreakerNodeId());
        }
    }

    // Filter out self-breaks from locksBrokenByTx, log breaker TLI events, and update TxStats.
    // Returns the count of locks broken by OTHER transactions (excluding self-breaks).
    size_t HandleBreakerLocks(
        const TVector<ui64>& locksBrokenByTx, ui64 selfTxId, ui64 querySpanId,
        TSysLocks& sysLocks, NKikimrDataEvents::TEvWriteResult& record,
        const TActorContext& ctx, TStringBuf message,
        const NKikimrDataEvents::TKqpLocks* kqpLocks = nullptr)
    {
        // Collect all lock IDs that belong to the current transaction.
        // In the OLTP sink model, a transaction reads with lockTxId=X and commits
        // with txId=Y. The commit write may break its own read lock (lockId=X),
        // but X != Y, so checking selfTxId alone is insufficient. The kqpLocks
        // contain the transaction's own lock descriptions with their LockIds.
        THashSet<ui64> selfLockIds;
        selfLockIds.insert(selfTxId);
        if (kqpLocks) {
            for (const auto& lock : kqpLocks->GetLocks()) {
                selfLockIds.insert(lock.GetLockId());
            }
        }

        TVector<ui64> otherLocksBroken;
        otherLocksBroken.reserve(locksBrokenByTx.size());
        for (const auto& lockId : locksBrokenByTx) {
            if (!selfLockIds.contains(lockId)) {
                otherLocksBroken.push_back(lockId);
            }
        }
        record.MutableTxStats()->SetLocksBrokenAsBreaker(otherLocksBroken.size());
        if (!otherLocksBroken.empty()) {
            auto victimQuerySpanIds = sysLocks.ExtractVictimQuerySpanIds(otherLocksBroken);

            // Resolve BreakerQuerySpanId: prefer the conflict-derived ID (set during CommitLock
            // from the stored conflict data — the actual query that wrote to the conflicting key).
            // Fall back to EvWrite's QuerySpanId when unavailable.
            ui64 primaryBreakerSpanId = 0;
            if (auto breakerQuerySpanId = sysLocks.GetCurrentBreakerQuerySpanId()) {
                primaryBreakerSpanId = *breakerQuerySpanId;
            }

            if (primaryBreakerSpanId != 0) {
                // Conflict-derived: report only the actual breaker query, not all shard writers.
                record.MutableTxStats()->AddBreakerQuerySpanIds(primaryBreakerSpanId);
            } else {
                // Direct write (no commit locks): use EvWrite's QuerySpanId.
                if (querySpanId != 0) {
                    record.MutableTxStats()->AddBreakerQuerySpanIds(querySpanId);
                    primaryBreakerSpanId = querySpanId;
                }
            }

            NDataIntegrity::LogLocksBroken(ctx, DataShard.TabletID(), message,
                otherLocksBroken, primaryBreakerSpanId, victimQuerySpanIds);

            for (ui64 lockId : otherLocksBroken) {
                auto lockInfo = DataShard.SysLocksTable().GetRawLock(lockId);
                if (lockInfo) {
                    lockInfo->ConsumeBreakerInfo();
                }
            }
        }
        return otherLocksBroken.size();
    }

    static TString SerializeWriteSeqNumResult(const NKikimrDataEvents::TEvWriteResult& record) {
        NKikimrDataEvents::TWriteSeqNumResult stored;
        if (record.HasTxStats()) {
            *stored.MutableTxStats() = record.GetTxStats();
        }
        TString serialized;
        Y_ENSURE(stored.SerializeToString(&serialized));
        return serialized;
    }

    // Classify the whole request on copies of the logical locks. ApplyLocks only
    // publishes these updates after every fresh operation has executed successfully.
    std::optional<EExecutionStatus> CheckWriteSeqNum(
            TWriteOperation* writeOp, TSetupSysLocks& guardLocks, bool allowAncestorLocks) {
        writeOp->DuplicateWriteOpIdxs.clear();
        writeOp->DuplicateTxStats.clear();
        const auto& operations = writeOp->GetWriteTx()->GetOperations();
        if (operations.empty() || !operations.front().GetWriteSeqNum().WriteSeqNum) {
            return std::nullopt;
        }
        if (!allowAncestorLocks && AnyOf(operations, [](const auto& op) { return !op.GetAncestors().empty(); })) {
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST,
                "Ancestor operations require EnableDataShardLocksTransferOnSplit");
            return EExecutionStatus::Executed;
        }
        // TPipeline::BuildOperation validates that all operations have WSNs with the same WriterIndex.
        const ui64 writerIndex = operations.front().GetWriteSeqNum().WriterIndex;
        auto& update = guardLocks.WriteSeqNumUpdate.Emplace(writerIndex, guardLocks.SysLocksTable.AvailableAncestorLocks());
        ui64 minWriteSeqNum = operations.front().GetWriteSeqNum().WriteSeqNum;
        THashSet<TString> replayedResults;
        for (size_t index = 0; index < operations.size(); ++index) {
            const auto& op = operations[index];
            auto result = update.StageOperation(guardLocks.Lock.Get(), DataShard.TabletID(),
                op.GetAncestors(), op.GetWriteSeqNum().WriteSeqNum, op.GetTableId().PathId);
            using EStatus = TLocksUpdate::TWriteSeqNumUpdate::EStatus;
            if (result.Status == EStatus::AncestorLimit) {
                // Publish only the rejection. None of this request's staged paths
                // or row operations may be applied, including its valid prefix.
                guardLocks.WriteSeqNumUpdate.Clear();
                writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, result.Error);
                if (!guardLocks.SysLocksTable.RejectAncestorLimit()) {
                    return EExecutionStatus::Executed;
                }
                DataShard.SubscribeNewLocks();
                writeOp->SetWaitCompletionFlag(true);
                return EExecutionStatus::ExecutedNoMoreRestarts;
            }
            if (result.Status != EStatus::Fresh && result.Status != EStatus::Duplicate) {
                auto status = NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST;
                if (result.Status == EStatus::LocksBroken) {
                    status = NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN;
                } else if (result.Status == EStatus::WrongShardState) {
                    status = NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE;
                }
                writeOp->SetError(status, result.Error);
                guardLocks.WriteSeqNumUpdate.Clear();
                return EExecutionStatus::Executed;
            }
            minWriteSeqNum = Min(minWriteSeqNum, op.GetWriteSeqNum().WriteSeqNum);
            if (result.Status != EStatus::Duplicate) {
                continue;
            }
            writeOp->DuplicateWriteOpIdxs.insert(index);
            if (!result.SerializedResult.empty() && replayedResults.insert(result.SerializedResult).second) {
                NKikimrDataEvents::TWriteSeqNumResult stored;
                if (!stored.ParseFromString(result.SerializedResult)) {
                    writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, TStringBuilder()
                        << "Failed to parse stored write result for writer " << writerIndex
                        << " seq num " << op.GetWriteSeqNum().WriteSeqNum << " at shard " << DataShard.TabletID());
                    guardLocks.WriteSeqNumUpdate.Clear();
                    return EExecutionStatus::Executed;
                }
                if (stored.HasTxStats()) {
                    writeOp->DuplicateTxStats.push_back(stored.GetTxStats());
                }
            }
        }
        // StageOperation requires ancestor operations to precede current ones.
        // Only a pure current request proves the writer has finished every ancestor.
        if (operations.front().GetAncestors().empty()) {
            update.GcWriteSeqNum = minWriteSeqNum;
        }
        return std::nullopt;
    }

    void AddLocksToResult(TWriteOperation* writeOp, ui64 querySpanId, const TActorContext& ctx,
        const NKikimrDataEvents::TKqpLocks* kqpLocks = nullptr)
    {
        NEvents::TDataEvents::TEvWriteResult& writeResult = *writeOp->GetWriteResult();

        auto [locks, locksBrokenByTx] = DataShard.SysLocksTable().ApplyLocks();
        HandleBreakerLocks(locksBrokenByTx, writeOp->GetTxId(), querySpanId,
            DataShard.SysLocksTable(), writeResult.Record, ctx,
            "Write transaction broke other locks", kqpLocks);
        YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "Add locks",
            {"result", locks.size()});
        for (const auto& lock : locks) {
            if (lock.IsError()) {
                YDB_LOG_NOTICE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::AddLocksToResult: lock is not set",
                    {"operation", *writeOp},
                    {"tabletId", DataShard.TabletID()},
                    {"lock", lock});
            }

            writeResult.AddTxLock(lock.LockId, lock.DataShard, lock.Generation, lock.Counter, lock.SchemeShard, lock.PathId, lock.HasWrites,
                lock.WriterIndex, lock.WriteSeqNum, lock.CreatedOn);

            YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "Add lock",
                {"result", writeResult.Record.GetTxLocks().rbegin()->ShortDebugString()});
        }
        DataShard.SubscribeNewLocks(ctx);

        // If all seqnums target the current shard (DataShard == 0), validate the lock's seqnum.
        // For ancestor-shard-only batches, the current-shard seqnum on the lock is 0 (not set).
        ui64 maxCurrentShardRequested = 0;
        ui64 writerIndex = 0;
        bool hasCurrentShardSeqNum = false;
        bool hasAncestorShardSeqNum = false;
        const ui64 tabletId = DataShard.TabletID();
        for (const auto& op : writeOp->GetWriteTx()->GetOperations()) {
            const ui64 requested = op.GetWriteSeqNum().WriteSeqNum;
            if (requested) {
                writerIndex = op.GetWriteSeqNum().WriterIndex;
                const ui64 ds = op.GetAncestors().empty() ? 0 : op.GetAncestors().front();
                if (ds == 0 || ds == tabletId) {
                    hasCurrentShardSeqNum = true;
                    if (requested > maxCurrentShardRequested) {
                        maxCurrentShardRequested = requested;
                    }
                } else {
                    hasAncestorShardSeqNum = true;
                }
            }
        }
        if (hasCurrentShardSeqNum && !hasAncestorShardSeqNum) {
            for (const auto& lock : locks) {
                Y_ENSURE(lock.IsError()
                             || (lock.WriterIndex == writerIndex && lock.WriteSeqNum >= maxCurrentShardRequested),
                         "Uncommitted write " << writerIndex << ":" << maxCurrentShardRequested
                         << " reported lock with " << lock.WriterIndex << ":" << lock.WriteSeqNum);
            }
        }
    }

    void StoreWriteSeqNumResult(TWriteOperation* writeOp, TSetupSysLocks& guardLocks, ILocksDb* db) {
        if (!guardLocks.WriteSeqNumUpdate || !guardLocks.WriteSeqNumUpdate->Applied) {
            return;
        }
        auto& update = *guardLocks.WriteSeqNumUpdate;

        auto lock = guardLocks.Lock;
        if (!lock) {
            return;
        }

        auto serialized = SerializeWriteSeqNumResult(writeOp->GetWriteResult()->Record);
        for (const auto& branch : update.Branches) {
            if (branch.Key.Owner == DataShard.TabletID()) {
                lock->SetWriteSeqNumResult(update.WriterIndex, serialized, db);
            } else {
                lock->SetAncestorBranchResult(branch.Key, update.WriterIndex, branch.Branch.ShardsPath,
                    branch.Branch.WriteSeqNum, serialized, db);
            }
        }
    }

    void ResetChanges(TDataShardUserDb& userDb, TTransactionContext& txc) {
        userDb.ResetCollectedChanges();

        if (txc.DB.HasChanges()) {
            txc.DB.RollbackChanges();
        }
    }

    bool CheckForVolatileReadDependencies(TDataShardUserDb& userDb, TWriteOperation& writeOp, TTransactionContext& txc, const TActorContext& ctx) {
        if (!userDb.GetVolatileReadDependencies().empty()) {
            YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::CheckForVolatileReadDependencies: aborting because volatile read dependencies",
                {"writeOp", writeOp},
                {"tabletId", DataShard.TabletID()});

            for (ui64 txId : userDb.GetVolatileReadDependencies()) {
                writeOp.AddVolatileDependency(txId);
                bool ok = DataShard.GetVolatileTxManager().AttachBlockedOperation(txId, writeOp.GetTxId());
                Y_ENSURE(ok, "Unexpected failure to attach TxId# " << writeOp.GetTxId() << " to volatile tx " << txId);
            }

            ResetChanges(userDb, txc);
            writeOp.ReleaseTxData(txc);

            return true;
        }

        return false;
    }

    void FillOps(const NTable::TScheme& scheme, const TUserTable& userTable, const NTable::TScheme::TTableInfo& tableInfo, const TValidatedWriteTxOperation& validatedOperation, ui32 rowIdx, TSmallVec<NTable::TUpdateOp>& ops) {
        const TSerializedCellMatrix& matrix = validatedOperation.GetMatrix();
        const auto& columnIds = validatedOperation.GetColumnIds();

        ops.clear();
        Y_ENSURE(matrix.GetColCount() >= userTable.KeyColumnIds.size());
        ops.reserve(matrix.GetColCount() - userTable.KeyColumnIds.size());

        for (ui16 valueColIdx = userTable.KeyColumnIds.size(); valueColIdx < matrix.GetColCount(); ++valueColIdx) {
            ui32 columnTag = columnIds[valueColIdx];
            const TCell& cell = matrix.GetCell(rowIdx, valueColIdx);

            const NScheme::TTypeId vtypeId = scheme.GetColumnInfo(&tableInfo, columnTag)->PType.GetTypeId();
            ops.emplace_back(columnTag, NTable::ECellOp::Set, cell.IsNull() ? TRawTypeValue() : TRawTypeValue(cell.Data(), cell.Size(), vtypeId));
        }
    };

    void FillKey(const NTable::TScheme& scheme, const TUserTable& userTable, const NTable::TScheme::TTableInfo& tableInfo, const TValidatedWriteTxOperation& validatedOperation, ui32 rowIdx, TSmallVec<TRawTypeValue>& key) {
        const TSerializedCellMatrix& matrix = validatedOperation.GetMatrix();

        key.clear();
        key.reserve(userTable.KeyColumnIds.size());
        for (ui16 keyColIdx = 0; keyColIdx < userTable.KeyColumnIds.size(); ++keyColIdx) {
            const TCell& cell = matrix.GetCell(rowIdx, keyColIdx);
            ui32 keyCol = tableInfo.KeyColumns[keyColIdx];
            if (cell.IsNull()) {
                key.emplace_back();
            } else {
                NScheme::TTypeId vtypeId = scheme.GetColumnInfo(&tableInfo, keyCol)->PType.GetTypeId();
                key.emplace_back(cell.Data(), cell.Size(), vtypeId);
            }
        }
    };

    EExecutionStatus OnTabletNotReadyException(TDataShardUserDb& userDb, TWriteOperation& writeOp, size_t operationIndexToPrecharge, TTransactionContext& txc, const TActorContext& ctx) {
        YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::OnTabletNotReadyException: tablet is not ready for execution",
            {"tabletId", DataShard.TabletID()},
            {"writeOp", writeOp});

        // Precharge
        if (operationIndexToPrecharge != SIZE_MAX) {
            const TValidatedWriteTx::TPtr& writeTx = writeOp.GetWriteTx();
            for (size_t operationIndex = operationIndexToPrecharge; operationIndex < writeTx->GetOperations().size(); ++operationIndex) {
                const TValidatedWriteTxOperation& validatedOperation = writeTx->GetOperations()[operationIndex];
                const ui64 tableId = validatedOperation.GetTableId().PathId.LocalPathId;
                const TTableId fullTableId(DataShard.GetPathOwnerId(), tableId);
                const TUserTable& userTable = *DataShard.GetUserTables().at(tableId);

                const NTable::TScheme& scheme = txc.DB.GetScheme();
                const NTable::TScheme::TTableInfo& tableInfo = *scheme.GetTableInfo(userTable.LocalTid);

                const TSerializedCellMatrix& matrix = validatedOperation.GetMatrix();
                const auto operationType = validatedOperation.GetOperationType();

                TSmallVec<TRawTypeValue> key;

                const bool operationNeedsRead =
                    operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT ||
                    operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE ||
                    operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INCREMENT ||
                    operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT ||
                    (operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT
                        && validatedOperation.GetDefaultFilledColumnCount() != 0) ||
                    (operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE
                        && userDb.GetCollectAffectedRows());

                if (operationNeedsRead || userDb.NeedToReadBeforeWrite(fullTableId)) {
                    const auto* collector = userDb.GetChangeCollector(fullTableId);
                    for (ui32 rowIdx = 0; rowIdx < matrix.GetRowCount(); ++rowIdx) {
                        FillKey(scheme, userTable, tableInfo, validatedOperation, rowIdx, key);
                        const bool needsMvccRead = collector && collector->NeedHistoricalPrecharge(fullTableId, key);
                        userDb.PrechargeRow(fullTableId, key, needsMvccRead);
                    }
                }
            }
        }

        DataShard.IncCounter(COUNTER_TX_TABLET_NOT_READY);

        ResetChanges(userDb, txc);
        writeOp.ReleaseTxData(txc);
        return EExecutionStatus::Restart;
    }

    bool OnUniqueConstrainException(TDataShardUserDb& userDb, TWriteOperation& writeOp, ui64 lockTxId, TTransactionContext& txc, const TActorContext& ctx) {
        if (CheckForVolatileReadDependencies(userDb, writeOp, txc, ctx)) {
            return false;
        }

        if (userDb.GetSnapshotReadConflict()) {
            YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::OnUniqueConstrainException: aborting, conflict with another transaction",
                {"writeOp", writeOp},
                {"tabletId", DataShard.TabletID()});
            writeOp.SetError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "Read conflict with concurrent transaction.");
            writeOp.GetWriteResult()->Record.MutableTxStats()->SetLocksBrokenAsVictim(1);
            NDataIntegrity::LogVictimDetected(ctx, DataShard.TabletID(), "Write transaction was a victim of broken locks",
                                              lockTxId ? DataShard.SysLocksTable().GetVictimQuerySpanIdForLock(lockTxId) : Nothing());
            if (lockTxId) {
                FillDeferredBreakerInfo(lockTxId, writeOp.GetWriteResult()->Record.MutableTxStats());
            }
        } else {
            YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::OnUniqueConstrainException: aborting, conflict with existing key",
                {"writeOp", writeOp},
                {"tabletId", DataShard.TabletID()});
            writeOp.SetError(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION, "Conflict with existing key.");
        }

        ResetChanges(userDb, txc);
        return true;
    }

    void DoUnsafeTruncateToUserDb(const TValidatedWriteTxOperation& validatedOperation, TConstArrayRef<ui64> preserveLockTxIds,
        ui64 txId, const TRowVersion& mvccVersion, TTransactionContext& txc, const TActorContext& ctx)
    {
        const ui64 tableId = validatedOperation.GetTableId().PathId.LocalPathId;
        const TTableId fullTableId(DataShard.GetPathOwnerId(), tableId);
        const TUserTable& userTable = *DataShard.GetUserTables().at(tableId);
        const ui32 localTid = userTable.LocalTid;

        // Every lock of this table is broken, except those of the user transaction that issued
        // the unsafe truncate - it must survive its own statement. Unlike the schema TRUNCATE
        // this does not go through SysLocks.RemoveSchema, which cannot spare anything.
        const auto lockStats = DataShard.SysLocksTable().BreakAllLocksExcept(fullTableId, preserveLockTxIds);

        DataShard.GetConflictsCache().GetTableCache(localTid).RemoveAllUncommittedWrites(txc.DB);

        txc.DB.Truncate(localTid);
        if (!DataShard.GetUserTables().at(tableId)->HnswIndexes.empty()) {
            txc.DB.OnCommit([self = &DataShard, localTid] { self->InvalidateHnswTable(localTid); });
        }

        // Unlike the schema TRUNCATE (see truncate_unit.cpp), the snapshot low watermark is
        // deliberately left alone. Reads of the issuing transaction carry the MVCC version pinned
        // when that transaction started, so advancing the watermark would break the transaction
        // that asked for the unsafe truncate. The cost is that a concurrent reader holding an older
        // snapshot silently observes an empty table - that is what "unsafe" stands for.

        DataShard.IncCounter(COUNTER_UNSAFE_TRUNCATE);

        NDataIntegrity::LogIntegrityTrailsUnsafeTruncate(ctx, DataShard.TabletID(), txId, tableId,
            TStringBuilder() << mvccVersion.Step << ":" << mvccVersion.TxId,
            lockStats.Broken, lockStats.Preserved);
    }

    void DoUpdateToUserDb(TDataShardUserDb& userDb, const TValidatedWriteTxOperation& validatedOperation, TTransactionContext& txc) {
        const ui64 tableId = validatedOperation.GetTableId().PathId.LocalPathId;
        const TTableId fullTableId(DataShard.GetPathOwnerId(), tableId);
        const TUserTable& userTable = *DataShard.GetUserTables().at(tableId);

        const NTable::TScheme& scheme = txc.DB.GetScheme();
        const NTable::TScheme::TTableInfo& tableInfo = *scheme.GetTableInfo(userTable.LocalTid);

        const TSerializedCellMatrix& matrix = validatedOperation.GetMatrix();
        const auto operationType = validatedOperation.GetOperationType();
        auto userCtx = validatedOperation.GetUserCtx();
        if (userCtx == nullptr) {
            userCtx = NACLib::TUserContextBuilder().Build();
        }

        TSmallVec<TRawTypeValue> key;
        TSmallVec<NTable::TUpdateOp> ops;
        const ui32 defaultFilledColumnCount = validatedOperation.GetDefaultFilledColumnCount();

        // Main update cycle

        bool notReady = false;
        for (ui32 rowIdx = 0; rowIdx < matrix.GetRowCount(); ++rowIdx)
        {
            FillKey(scheme, userTable, tableInfo, validatedOperation, rowIdx, key);

            switch (operationType) {
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.UpsertRow(fullTableId, key, ops, defaultFilledColumnCount, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.ReplaceRow(fullTableId, key, ops, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE: {
                    userDb.EraseRow(fullTableId, key, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.InsertRow(fullTableId, key, ops, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.UpdateRow(fullTableId, key, ops, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INCREMENT: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.IncrementRow(fullTableId, key, ops, false /*insertMissing*/, userCtx);
                    break;
                }
                case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT: {
                    FillOps(scheme, userTable, tableInfo, validatedOperation, rowIdx, ops);
                    userDb.IncrementRow(fullTableId, key, ops, true /*insertMissing*/, userCtx);
                    break;
                }
                default:
                    // Checked before in TWriteOperation
                    Y_ENSURE(false, operationType << " operation is not supported now");
            }
        }
        if (notReady) {
            throw TNotReadyTabletException();
        }

        // Counters

        switch (operationType) {
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT:
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE:
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT:
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE:
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT:
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INCREMENT: {
                DataShard.IncCounter(COUNTER_WRITE_ROWS, matrix.GetRowCount());
                DataShard.IncCounter(COUNTER_WRITE_BYTES, matrix.GetBuffer().size());
                break;
            }
            case NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE: {
                DataShard.IncCounter(COUNTER_ERASE_ROWS, matrix.GetRowCount());
                break;
            }
            default:
                // Checked before in TWriteOperation
                Y_ENSURE(false, operationType << " operation is not supported now");
        }
    }

    bool HasExpectedLock(const NKikimrDataEvents::TLock& lock) const {
        const auto info = DataShard.SysLocksTable().GetRawLock(lock.GetLockId());
        // A matching id alone does not identify a transferred ancestor lock.
        return info && (lock.GetDataShard() == DataShard.TabletID()
            || info->GetAncestorLocks().contains(TLockKey{lock.GetDataShard(), lock.GetCreatedOn()}));
    }

    std::optional<EExecutionStatus> CheckCommitRetry(TWriteOperation& op, NIceDb::TNiceDb& db,
            const NKikimrDataEvents::TKqpLocks& locks) {
        using TResult = NKikimrDataEvents::TEvWriteResult;
        TWriteOperation::TCommitHistory history;
        if (!DataShard.LoadCommitResults(db, op.GetCommitId(), history)) {
            return EExecutionStatus::Restart;
        }

        if (op.IsImmediate() && !history.empty()) {
            // An immediate commit is final even when its deltas still depend on a volatile predecessor.
            // Once KQP has proposed a distributed attempt it never retries in immediate mode.
            Y_ENSURE(history.size() == 1);
            auto reply = std::make_unique<NEvents::TDataEvents::TEvWriteResult>();
            reply->Record = std::move(*history.front());
            if (reply->IsComplete()) {
                Y_ENSURE(!reply->Record.HasStep() && reply->Record.HasCommitVersion());
                // FinishProposeWrite gates the reply on this version, not the retry's new one.
                op.CachedMvccVersion = TRowVersion::FromProto(reply->Record.GetCommitVersion());
            } else {
                op.SetAbortedFlag();
            }
            op.SetWriteResult(std::move(reply));
            return EExecutionStatus::ExecutedNoMoreRestarts;
        }

        auto& manager = DataShard.GetVolatileTxManager();
        // Wait for all volatile transactions that appear in our commit history or own our locks.
        for (const auto& result : history) {
            Y_ENSURE(result->GetTxId() != op.GetTxId());
            if (manager.AttachWaitingRemovalOperation(result->GetTxId(), op.GetTxId())) {
                op.AddVolatileDependency(result->GetTxId());
            }
        }
        for (const auto& lock : locks.GetLocks()) {
            if (const auto* owner = manager.FindByCommitTxId(lock.GetLockId())) {
                Y_ENSURE(manager.AttachWaitingRemovalOperation(owner->TxId, op.GetTxId()));
                op.AddVolatileDependency(owner->TxId);
            }
        }
        if (op.HasVolatileDependencies()) {
            // Re-read the history on wakeup. An abort may replace or erase a vote.
            return EExecutionStatus::Continue;
        }

        if (!history.empty()) {
            if (AnyOf(history, [](const auto& result) { return result->GetStatus() == TResult::STATUS_ABORTED_NOT_FATAL; })) {
                op.SetError(TResult::STATUS_INTERNAL_ERROR, "Unexpected non-fatal abort in CommitResults");
                return std::nullopt;
            }
            // After a split the distributed retry is planned above the inherited ImmediateWriteEdge.
            // Even on a non-fatal abort, CompleteTx advances CompleteEdge to the retry's version
            // before CompleteWrite sends history. Reads already include the original IMMEDIATE
            // commit, so replaying its success needs no separate wait for the mediator.
            op.History = std::move(history);
            op.SetError(TResult::STATUS_ABORTED_NOT_FATAL, "A previous commit attempt has a recorded result");
        } else if (op.WriteRequest->Record.GetMayHaveCommittedBefore()
                && !AnyOf(locks.GetLocks(), [&](const auto& lock) { return HasExpectedLock(lock); })) {
            op.SetError(TResult::STATUS_UNDETERMINED, "Neither commit results nor expected locks remain on the shard");
        }
        return std::nullopt;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        TWriteOperation* writeOp = TWriteOperation::CastWriteOperation(op);
        const ui64 tabletId = DataShard.TabletID();

        const bool allowAncestorLocks =
            AppData()->FeatureFlags.GetEnableDataShardLocksTransferOnSplit();

        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: executing write operation",
            {"operation", *op},
            {"tabletId", tabletId});

        if (writeOp->GetWriteResult() || op->HasResultSentFlag() || op->IsImmediate() && CheckRejectDataTx(op, ctx)) {
            return EExecutionStatus::Executed;
        }

        if (op->HasWaitingForGlobalTxIdFlag()) {
            return EExecutionStatus::Continue;
        }

        if (op->IsImmediate()) {
            // Every time we execute immediate transaction we may choose a new mvcc version
            op->CachedMvccVersion.reset();
        }

        const TValidatedWriteTx::TPtr& writeTx = writeOp->GetWriteTx();
        size_t validatedOperationIndex = SIZE_MAX;

        DataShard.ReleaseCache(*writeOp);

        if (writeOp->IsTxDataReleased()) {
            switch (Pipeline.RestoreWriteTx(writeOp, txc)) {
                case ERestoreDataStatus::Ok:
                    break;

                case ERestoreDataStatus::Restart:
                    return EExecutionStatus::Restart;

                case ERestoreDataStatus::Error:
                    // For immediate transactions we want to translate this into a propose failure
                    if (op->IsImmediate()) {
                        Y_ENSURE(!writeTx->Ready());
                        writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, writeTx->GetErrStr());
                        return EExecutionStatus::Executed;
                    }

                    // For planned transactions errors are not expected
                    Y_ENSURE(false, "Failed to restore tx data: " << writeTx->GetErrStr());
            }
        }

        TDataShardLocksDb locksDb(DataShard, txc);
        TSetupSysLocks guardLocks(op, DataShard, &locksDb);

        if (op->IsImmediate() && !writeOp->ReValidateKeys(txc.DB.GetScheme())) {
            // Immediate transactions may be reordered with schema changes and become invalid
            Y_ENSURE(!writeTx->Ready());
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, writeTx->GetErrStr());
            return EExecutionStatus::Executed;
        }

        if (writeTx->CheckCancelled()) {
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED, "Tx was cancelled");
            DataShard.IncCounter(COUNTER_WRITE_CANCELLED);
            writeOp->ReleaseTxData(txc);
            return EExecutionStatus::Executed;
        }

        const ui64 txId = op->GetTxId();
        const auto* kqpLocks = writeTx->GetKqpLocks() ? &writeTx->GetKqpLocks().value() : nullptr;
        const ui64 requestedCommitId = writeOp->GetCommitId();
        const bool rollback = requestedCommitId && kqpLocks->GetOp() == NKikimrDataEvents::TKqpLocks::Rollback;
        // A rollback may precede the first local vote. Without saved state the
        // regular rollback path below still releases locks supplied by KQP.
        if (rollback && DataShard.HasCommitState(requestedCommitId)) {
            if (!DataShard.CleanupCommit(requestedCommitId, txc)) {
                return EExecutionStatus::Restart;
            }
            writeOp->SetWriteResult(NEvents::TDataEvents::TEvWriteResult::BuildCompleted(tabletId, txId));
            return EExecutionStatus::ExecutedNoMoreRestarts;
        }

        NMiniKQL::TEngineHostCounters engineHostCounters;
        const auto mvccVersion = DataShard.GetMvccVersion(writeOp);

        TDataShardUserDb userDb(DataShard, txc.DB, op->GetGlobalTxId(), mvccVersion, engineHostCounters, TAppData::TimeProvider->Now());
        userDb.SetIsWriteTx(true);
        userDb.SetIsImmediateTx(op->IsImmediate());
        userDb.SetLockTxId(writeTx->GetLockTxId());
        userDb.SetLockNodeId(writeTx->GetLockNodeId());
        userDb.SetLockMode(writeTx->GetLockMode());
        userDb.SetCollectAffectedRows(writeTx->GetCollectAffectedRows());

        if (op->HasVolatilePrepareFlag() || op->GetRemainReadSets()) {
            userDb.SetVolatileTxId(txId);
        }

        if (auto mvccSnapshot = writeTx->GetMvccSnapshot()) {
            userDb.SetSnapshotVersion(*mvccSnapshot);
        }

        bool preparedOutReadSets = false;
        bool keepOutReadSets = writeOp->IsOutRSStored();

        const ui64 commitId = rollback ? 0 : requestedCommitId;
        const ui32 ownerNodeId = writeOp->GetTarget().NodeId();
        NIceDb::TNiceDb db(txc.DB);

        auto persistCommitResult = [&] {
            DataShard.PersistCommitResult(db, commitId, ownerNodeId, writeOp->GetWriteResult()->Record);
            DataShard.TrackCommitOwner(commitId, ownerNodeId);
        };

        auto persistCommitLocks = [&](bool eraseLocks) {
            Y_ENSURE(commitId && kqpLocks);
            auto& sysLocks = DataShard.SysLocksTable();
            absl::flat_hash_set<ui64> processedLockIds;
            for (const auto& lock : kqpLocks->GetLocks()) {
                const ui64 lockId = lock.GetLockId();
                // Several ancestor descriptions can name the same physical lock after a merge.
                if (!processedLockIds.insert(lockId).second) {
                    continue;
                }
                // Cleanup uses the physical LockId even if the logical lock is already gone.
                DataShard.PersistCommitLock(db, commitId, lockId, ownerNodeId);
                if (eraseLocks) {
                    sysLocks.EraseLock(lockId);
                }
            }
        };

        auto ensureAbortOutReadSets = [&](ui32 flags = 0) -> std::optional<EExecutionStatus> {
            if (!op->IsImmediate() && !keepOutReadSets) {
                op->OutReadSets().clear();
                op->AwaitingDecisions().clear();
                KqpFillOutReadSets(op->OutReadSets(), kqpLocks, NKikimrTx::TReadSetData::DECISION_ABORT, tabletId);
                if (!op->OutReadSets().empty()) {
                    DataShard.PrepareAndSaveOutReadSets(op->GetStep(), op->GetTxId(), op->OutReadSets(), op->PreparedOutReadSets(), txc, ctx, flags);
                    preparedOutReadSets = true;
                }
                keepOutReadSets = true;

                if (preparedOutReadSets && !op->PreparedOutReadSets().empty()) {
                    op->SetWaitCompletionFlag(true);
                    return EExecutionStatus::DelayCompleteNoMoreRestarts;
                }
            }

            return std::nullopt;
        };

        try {
            const auto& inReadSets = op->InReadSets();
            auto& awaitingDecisions = op->AwaitingDecisions();
            auto& outReadSets = op->OutReadSets();
            bool useGenericReadSets = true;
            TSysLocks& sysLocks = DataShard.SysLocksTable();

            ui64 consumedMemory = writeTx->GetTxSize();
            if (MaybeRequestMoreTxMemory(consumedMemory, txc)) {
                YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: requested more memory",
                    {"operation", *op},
                    {"tabletId", tabletId},
                    {"requestedMemory", txc.GetRequestedMemory()});

                DataShard.IncCounter(COUNTER_TX_WAIT_RESOURCE);
                return EExecutionStatus::Restart;
            }

            if (guardLocks.LockTxId) {
                auto abortLock = [&]() {
                    YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: aborting because it cannot acquire locks",
                        {"operation", *op},
                        {"tabletId", tabletId});
                    writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "Operation is aborting because it cannot acquire locks");
                    writeOp->GetWriteResult()->Record.MutableTxStats()->SetLocksBrokenAsVictim(1);
                    NDataIntegrity::LogVictimDetected(ctx, tabletId, "Write transaction was a victim of broken locks",
                                                      DataShard.SysLocksTable().GetVictimQuerySpanIdForLock(guardLocks.LockTxId));
                    FillDeferredBreakerInfo(guardLocks.LockTxId, writeOp->GetWriteResult()->Record.MutableTxStats());
                    return EExecutionStatus::Executed;
                };

                const bool hasWriteSeqNum = !writeTx->GetOperations().empty()
                    && writeTx->GetOperations().front().GetWriteSeqNum().WriteSeqNum;
                switch (DataShard.SysLocksTable().EnsureCurrentLock(!hasWriteSeqNum)) {
                    case EEnsureCurrentLock::Success:
                        // Lock is valid, we may continue with reads and side-effects
                        break;

                    case EEnsureCurrentLock::Broken:
                        // Lock is valid, but broken, we could abort early in some
                        // cases, but it doesn't affect correctness.
                        if (!op->IsReadOnly()) {
                            return abortLock();
                        }
                        break;

                    case EEnsureCurrentLock::TooMany:
                        // Lock cannot be created, it's not necessarily a problem
                        // for read-only transactions, for non-readonly we need to
                        // abort;
                        if (!op->IsReadOnly()) {
                            return abortLock();
                        }
                        break;

                    case EEnsureCurrentLock::Abort:
                        // Lock cannot be created and we must abort
                        return abortLock();

                    case EEnsureCurrentLock::Missing:
                        Y_ENSURE(hasWriteSeqNum);
                        break;
                }

                if (auto status = CheckWriteSeqNum(writeOp, guardLocks, allowAncestorLocks)) {
                    return *status;
                }
                // Create a missing physical lock after WSN validation; discard staged updates on failure.
                if (hasWriteSeqNum && !guardLocks.Lock && sysLocks.EnsureCurrentLock() != EEnsureCurrentLock::Success) {
                    guardLocks.WriteSeqNumUpdate.Clear();
                    return abortLock();
                }
            }

            Y_DEFER {
                // We need to clear OutReadSets and AwaitingDecisions for
                // volatile transactions, except when we commit them.
                if (!keepOutReadSets) {
                    outReadSets.clear();
                    awaitingDecisions.clear();
                }
            };

            if (commitId) {
                if (auto status = CheckCommitRetry(*writeOp, db, *kqpLocks)) {
                    return *status;
                }
                if (writeOp->GetWriteResult()) {
                    // NOTE: In principle, we could recompute UNDETERMINED on retry instead of persisting it.
                    if (writeOp->GetWriteResult()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_UNDETERMINED) {
                        persistCommitResult();
                    }
                    // KQP keeps the first fatal error. Without FLAG_NOT_FATAL, a peer's
                    // STATUS_ABORTED could mask our UNDETERMINED if it arrives first.
                    return ensureAbortOutReadSets(NKikimrTx::TEvReadSet::FLAG_NOT_FATAL)
                        .value_or(EExecutionStatus::ExecutedNoMoreRestarts);
                }
            }

            const bool requireReadOnlyLocks = op->IsReadOnly() || op->HasFlag(TTxFlags::ReadOnlyPrepare);

            auto [decision, brokenLocks] = [&]() {
                if (op->HasVolatilePrepareFlag()) {
                    return KqpValidateVolatileTx(sysLocks, kqpLocks, useGenericReadSets, txId, op->GetStep(), commitId,
                        op->DelayedInReadSets(), awaitingDecisions, outReadSets, allowAncestorLocks, requireReadOnlyLocks);
                }
                auto [validated, brokenLocks] = KqpValidateLocks(sysLocks, kqpLocks, useGenericReadSets, inReadSets,
                    allowAncestorLocks, requireReadOnlyLocks, commitId != 0);
                return std::tuple(validated ? EVolatileReadSetDecision::Commit : EVolatileReadSetDecision::Abort,
                    std::move(brokenLocks));
            }();

            if (decision == EVolatileReadSetDecision::Retry) {
                // No local vote was recorded. Preserve the locks and deltas for a new TxId.
                Y_ENSURE(commitId && brokenLocks.empty());
                writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL,
                    "Distributed commit attempt aborted by a readset");
                persistCommitLocks(/* eraseLocks */ false);
                // This path saves no commit result, so register the owner here.
                DataShard.TrackCommitOwner(commitId, ownerNodeId);

                // Neither remaining unit (CompleteWrite or CompletedOperations) can restart the LocalDB transaction.
                // CompleteWrite sends the reply after commit even without WaitCompletion.
                return ensureAbortOutReadSets(NKikimrTx::TEvReadSet::FLAG_NOT_FATAL).value_or(EExecutionStatus::Executed);
            }

            if (decision == EVolatileReadSetDecision::Abort) {
                const bool localCommitError = commitId && !brokenLocks.empty();
                // Local validation reports the broken locks. A peer can abort
                // the attempt even when all of our locks are valid.
                if (commitId && brokenLocks.empty()) {
                    writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED,
                        "Distributed commit aborted by a readset");
                } else {
                    YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: aborting because locks are not valid",
                        {"operation", *op},
                        {"tabletId", tabletId});
                    writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "Operation is aborting because locks are not valid");
                    writeOp->GetWriteResult()->Record.MutableTxStats()->SetLocksBrokenAsVictim(brokenLocks.size());

                    // Get victim QuerySpanId from the first broken lock
                    TMaybe<ui64> victimQuerySpanId = brokenLocks.empty() ? Nothing()
                        : sysLocks.GetVictimQuerySpanIdForLock(brokenLocks[0].GetLockId());
                    NDataIntegrity::LogVictimDetected(ctx, tabletId, "Write transaction was a victim of broken locks",
                                                      victimQuerySpanId);

                    auto* txStats = writeOp->GetWriteResult()->Record.MutableTxStats();
                    for (auto& brokenLock : brokenLocks) {
                        FillDeferredBreakerInfo(brokenLock.GetLockId(), txStats);
                        writeOp->GetWriteResult()->Record.MutableTxLocks()->Add()->Swap(&brokenLock);
                    }
                }

                if (localCommitError) {
                    persistCommitLocks(/* eraseLocks */ true);
                } else {
                    KqpEraseLocks(kqpLocks, sysLocks, allowAncestorLocks);
                }
                auto [_, locksBrokenByTxCleanup] = sysLocks.ApplyLocks();
                HandleBreakerLocks(locksBrokenByTxCleanup, writeOp->GetTxId(), guardLocks.QuerySpanId,
                    sysLocks, writeOp->GetWriteResult()->Record, ctx,
                    "Write transaction aborted, broke other transaction locks during cleanup");
                DataShard.SubscribeNewLocks(ctx);

                if (localCommitError) {
                    persistCommitResult();
                }

                if (auto status = ensureAbortOutReadSets()) {
                    return *status;
                }

                if (locksDb.HasChanges() || localCommitError) {
                    op->SetWaitCompletionFlag(true);
                    return EExecutionStatus::ExecutedNoMoreRestarts;
                }
                return EExecutionStatus::Executed;
            }

            const bool isArbiter = op->HasVolatilePrepareFlag() && KqpLocksIsArbiter(tabletId, kqpLocks);

            // Only a distributed vote needs to retain locks until the final decision.
            // IMMEDIATE has already decided to commit, so ApplyLocks erases its locks below.
            // The result stays available for retries until Rollback or loss of the CommitId handle.
            const bool retryablePrepare = commitId && op->HasVolatilePrepareFlag();
            auto retainedLocks = KqpCommitLocks(kqpLocks, sysLocks, userDb, allowAncestorLocks, retryablePrepare);

            if (writeTx->HasOperations()) {
                for (validatedOperationIndex = 0; validatedOperationIndex < writeTx->GetOperations().size(); ++validatedOperationIndex) {
                    if (writeOp->DuplicateWriteOpIdxs.contains(validatedOperationIndex)) {
                        continue;
                    }
                    const TValidatedWriteTxOperation& validatedOperation = writeTx->GetOperations()[validatedOperationIndex];
                    if (writeOp->WriteRequest) {
                        const auto& protoOperations = writeOp->WriteRequest->Record.GetOperations();
                        if (validatedOperationIndex < static_cast<size_t>(protoOperations.size())) {
                            const auto& protoOp = protoOperations.Get(validatedOperationIndex);
                            if (protoOp.HasQuerySpanId() && protoOp.GetQuerySpanId() != 0) {
                                guardLocks.QuerySpanId = protoOp.GetQuerySpanId();
                            }
                        }
                    }
                    if (validatedOperation.GetOperationType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSAFE_TRUNCATE) {
                        DoUnsafeTruncateToUserDb(validatedOperation, writeTx->GetPreserveLockTxIds(),
                            writeOp->GetTxId(), mvccVersion, txc, ctx);
                        continue;
                    }

                    DoUpdateToUserDb(userDb, validatedOperation, txc);
                    YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: executed write operation for row",
                        {"operation", *writeOp},
                        {"tabletId", DataShard.TabletID()},
                        {"count", validatedOperation.GetMatrix().GetRowCount()});
                }
                validatedOperationIndex = SIZE_MAX;
                DataShard.AddRecentWriteForTli(mvccVersion, guardLocks.QuerySpanId, writeOp->GetTarget().NodeId());
            } else {
                YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: skip empty write operation",
                    {"operation", *writeOp},
                    {"tabletId", DataShard.TabletID()});
            }

            if (CheckForVolatileReadDependencies(userDb, *writeOp, txc, ctx))
                return EExecutionStatus::Continue;

            writeOp->SetWriteResult(NEvents::TDataEvents::TEvWriteResult::BuildCompleted(tabletId, writeOp->GetTxId()));

            auto& writeResult = writeOp->GetWriteResult();
            writeResult->Record.SetOrderId(op->GetTxId());
            if (!op->IsImmediate())
                writeResult->Record.SetStep(op->GetStep());

            if (Pipeline.AddLockDependencies(op, guardLocks)) {
                userDb.ResetCollectedChanges();
                if (txc.DB.HasChanges()) {
                    txc.DB.RollbackChanges();
                }
                writeOp->ReleaseTxData(txc);
                return EExecutionStatus::Continue;
            }

            // Note: any transaction (e.g. immediate or non-volatile) may decide to commit as volatile due to dependencies
            // Such transactions would have no participants and become immediately committed
            auto commitTxIds = userDb.GetVolatileCommitTxIds();
            // A retryable lock-only participant still needs a final decision from its peers.
            if (commitTxIds || isArbiter || retryablePrepare) {
                if (op->GetRemainReadSets()) {
                    for (const auto& [key, received] : inReadSets) {
                        if (received.empty()) {
                            awaitingDecisions.insert(key.first);
                        }
                    }
                }
                TVector<ui64> participants(awaitingDecisions.begin(), awaitingDecisions.end());
                for (ui64 lockId : retainedLocks) {
                    DataShard.PersistCommitLock(db, commitId, lockId, ownerNodeId);
                }
                DataShard.GetVolatileTxManager().PersistAddVolatileTx(
                    userDb.GetVolatileTxId(),
                    mvccVersion,
                    commitTxIds,
                    userDb.GetVolatileDependencies(),
                    participants,
                    userDb.GetChangeGroup(),
                    userDb.GetVolatileCommitOrdered(),
                    isArbiter,
                    /* disable expectations */ !participants.empty() && !op->HasVolatilePrepareFlag(),
                    txc,
                    commitId,
                    std::move(retainedLocks)
                );
            } else {
                awaitingDecisions.clear();
            }

            if (userDb.GetPerformedUserReads()) {
                op->SetPerformedUserReads(true);
            }

            if (op->HasVolatilePrepareFlag()) {
                // Notify other shards about our expectations as soon as possible, even before we commit
                for (ui64 target : op->AwaitingDecisions()) {
                    if (DataShard.AddExpectation(target, op->GetStep(), op->GetTxId())) {
                        DataShard.SendReadSetExpectation(ctx, op->GetStep(), op->GetTxId(), tabletId, target);
                    }
                }
            }

            if (!op->IsImmediate() && !keepOutReadSets) {
                if (op->OutReadSets().empty() && !op->HasVolatilePrepareFlag()) {
                    KqpFillOutReadSets(outReadSets, kqpLocks, NKikimrTx::TReadSetData::DECISION_COMMIT, tabletId);
                }
                if (!op->OutReadSets().empty()) {
                    DataShard.PrepareAndSaveOutReadSets(op->GetStep(), op->GetTxId(), op->OutReadSets(), op->PreparedOutReadSets(), txc, ctx);
                    preparedOutReadSets = true;
                }
                keepOutReadSets = true;
            }

            // Note: may erase persistent locks, must be after we persist volatile tx
            AddLocksToResult(writeOp, guardLocks.QuerySpanId, ctx, kqpLocks);

            if (!guardLocks.LockTxId) {
                mvccVersion.ToProto(writeResult->Record.MutableCommitVersion());
            }

            if (auto changes = std::move(userDb.GetCollectedChanges())) {
                op->ChangeRecords() = std::move(changes);
            }

            const auto& counters = userDb.GetCounters();
            KqpUpdateDataShardStatCounters(DataShard, counters);
            auto* txStats = writeResult->Record.MutableTxStats();
            KqpFillTxStats(DataShard, counters, *txStats);
            for (const auto& stats : writeOp->DuplicateTxStats) {
                MergeDuplicateTxStats(*txStats, stats);
            }

            StoreWriteSeqNumResult(writeOp, guardLocks, &locksDb);
            if (commitId) {
                // IMMEDIATE has released its locks. Any pending deltas belong to the
                // volatile transaction, so result cleanup needs no links to those locks.
                persistCommitResult();
            }

        } catch (const TNeedGlobalTxId&) {
            Y_ENSURE(op->GetGlobalTxId() == 0,
                "Unexpected TNeedGlobalTxId exception for write operation with TxId# " << op->GetGlobalTxId());
            Y_ENSURE(op->IsImmediate(),
                "Unexpected TNeedGlobalTxId exception for a non-immediate write operation with TxId# " << op->GetTxId());

            ctx.Send(MakeTxProxyID(),
                new TEvTxUserProxy::TEvAllocateTxId(),
                0, op->GetTxId());
            op->SetWaitingForGlobalTxIdFlag();

            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }
            return EExecutionStatus::Continue;
        } catch (const TNotReadyTabletException&) {
            return OnTabletNotReadyException(userDb, *writeOp, validatedOperationIndex, txc, ctx);
        } catch (const TLockedWriteLimitException&) {
            userDb.ResetCollectedChanges();

            // Note: we don't return TxLocks in the reply since all changes are rolled back and lock is unaffected
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, TStringBuilder() << "Shard " << tabletId << " cannot write more uncommitted changes");

            // Transaction may have made some changes before it hit the limit,
            // so we need to roll them back.
            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }

            guardLocks.WriteSeqNumUpdate.Clear();

            if (auto status = ensureAbortOutReadSets()) {
                return *status;
            }

            writeOp->ReleaseTxData(txc);
            return EExecutionStatus::Executed;
        } catch (const TUniqueConstrainException&) {
            // TODO: If PREPARE supports INSERT with CommitId != 0, persist the fatal
            // error in CommitResults after rollback so retries return the same error.
            if (!OnUniqueConstrainException(userDb, *writeOp, guardLocks.LockTxId, txc, ctx)) {
                return EExecutionStatus::Continue;
            }

            // INSERT with unique constrain violation are also counted as read for stats.
            const auto& counters = userDb.GetCounters();
            KqpUpdateDataShardStatCounters(DataShard, counters);
            KqpFillTxStats(DataShard, counters, *writeOp->GetWriteResult()->Record.MutableTxStats());

            guardLocks.WriteSeqNumUpdate.Clear();

            if (auto status = ensureAbortOutReadSets()) {
                return *status;
            }

            writeOp->ReleaseTxData(txc);
            return EExecutionStatus::Executed;
        } catch (const TSerializableIsolationException&) {
            if (CheckForVolatileReadDependencies(userDb, *writeOp, txc, ctx)) {
                return EExecutionStatus::Continue;
            }

            YDB_LOG_TRACE_CTX_COMP(ctx, NKikimrServices::TX_DATASHARD, "TExecuteWriteUnit::Execute: aborting, write conflict with concurrent transaction",
                {"operation", *writeOp},
                {"tabletId", DataShard.TabletID()});
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "Write conflict with concurrent transaction.");
            writeOp->GetWriteResult()->Record.MutableTxStats()->SetLocksBrokenAsVictim(1);
            NDataIntegrity::LogVictimDetected(ctx, DataShard.TabletID(), "Write transaction was a victim of broken locks",
                                              guardLocks.LockTxId ? DataShard.SysLocksTable().GetVictimQuerySpanIdForLock(guardLocks.LockTxId) : Nothing());
            if (guardLocks.LockTxId) {
                FillDeferredBreakerInfo(guardLocks.LockTxId, writeOp->GetWriteResult()->Record.MutableTxStats());
            }

            ResetChanges(userDb, txc);
            guardLocks.WriteSeqNumUpdate.Clear();

            if (auto status = ensureAbortOutReadSets()) {
                return *status;
            }

            return EExecutionStatus::Executed;
        } catch (const TKeySizeConstraintException&) {
            writeOp->SetError(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION, TStringBuilder() << "Size of key in secondary index is more than " << NLimits::MaxWriteKeySize);
            txc.DB.RollbackChanges();
            YDB_LOG_ERROR_CTX_COMP(ctx, NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION, "TExecuteWriteUnit::Execute: aborting, secondary index key is too big",
                {"operation", *writeOp},
                {"tabletId", DataShard.TabletID()});

            guardLocks.WriteSeqNumUpdate.Clear();

            if (auto status = ensureAbortOutReadSets()) {
                return *status;
            }

            return EExecutionStatus::Executed;
        }

        Pipeline.AddCommittingOp(op);

        op->ResetCurrentTimer();

        if (txc.DB.HasChanges()) {
            op->SetWaitCompletionFlag(true);
        }

        if (preparedOutReadSets && !op->PreparedOutReadSets().empty()) {
            return EExecutionStatus::DelayCompleteNoMoreRestarts;
        }

        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    void Complete(TOperation::TPtr op, const TActorContext& ctx) override {
        if (!op->PreparedOutReadSets().empty()) {
            DataShard.SendReadSets(ctx, std::move(op->PreparedOutReadSets()));
        }
    }

};  // TExecuteWriteUnit

THolder<TExecutionUnit> CreateExecuteWriteUnit(TDataShard& self, TPipeline& pipeline) {
    return THolder(new TExecuteWriteUnit(self, pipeline));
}

} // NDataShard
} // NKikimr
