#include "datashard_active_transaction.h"
#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"
#include "setup_sys_locks.h"
#include "datashard_locks_db.h"

namespace NKikimr {
namespace NDataShard {

class TExecuteCommitWritesTxUnit : public TExecutionUnit {
public:
    TExecuteCommitWritesTxUnit(TDataShard& self, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::ExecuteCommitWritesTx, false, self, pipeline)
    {
    }

    bool IsReadyToExecute(TOperation::TPtr op) const override {
        if (DataShard.IsStopping()) {
            // Avoid doing any new work when datashard is stopping
            return false;
        }

        return !op->HasRuntimeConflicts();
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsCommitWritesTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        TDataShardLocksDb locksDb(DataShard, txc);
        TSetupSysLocks guardLocks(op, DataShard, &locksDb);

        const auto& commitTx = tx->GetCommitWritesTx()->GetBody();
        const auto mvccVersion = DataShard.GetMvccVersion(op.Get());

        const auto& tableId = commitTx.GetTableId();
        const auto& tableInfo = *DataShard.GetUserTables().at(tableId.GetTableId());
        const ui64 writeTxId = commitTx.GetWriteTxId();

        auto buildUnsuccessfulResult = [&](const TString& reason) {
            op->SetAbortedFlag();
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::EXEC_ERROR)->AddError(
                NKikimrTxDataShard::TError::WRONG_SHARD_STATE, reason);
            return EExecutionStatus::Executed;
        };

        if (!tableInfo.IsReplicated() && !tableInfo.IsIncrementalRestore()) {
            return buildUnsuccessfulResult(
                TStringBuilder()
                    << "CommitWrites refers to table "
                    << tableId.GetOwnerId() << ":" << tableId.GetTableId()
                    << " that is not replicated at shard "
                    << DataShard.TabletID());
        }

        if (txc.DB.HasRemovedTx(tableInfo.LocalTid, writeTxId)) {
            return buildUnsuccessfulResult(
                TStringBuilder()
                    << "CommitWrites refers to WriteTxId " << writeTxId
                    << " that is already removed from table "
                    << tableId.GetOwnerId() << ":" << tableId.GetTableId()
                    << " at shard " << DataShard.TabletID());
        }

        const TTableId fullTableId(tableId.GetOwnerId(), tableId.GetTableId());

        // FIXME: temporary break all locks, but we want to be smarter about which locks we break
        DataShard.SysLocksTable().BreakAllLocks(fullTableId);
        txc.DB.CommitTx(tableInfo.LocalTid, writeTxId, mvccVersion);
        DataShard.CommitHnswIndexChanges(tableInfo.LocalTid, writeTxId, mvccVersion, txc.DB);
        DataShard.GetConflictsCache().GetTableCache(tableInfo.LocalTid).RemoveUncommittedWrites(writeTxId, txc.DB);

        if (Pipeline.AddLockDependencies(op, guardLocks)) {
            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }
            return EExecutionStatus::Continue;
        }

        if (DataShard.HasLockChangeRecords(writeTxId)) {
            NIceDb::TNiceDb db(txc.DB);
            const ui64 group = op->IsImmediate() ? DataShard.AllocateChangeRecordGroup(db) : 0;
            DataShard.CommitLockChangeRecordsByPages(db, writeTxId, group, mvccVersion, op->ChangeRecords());
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        DataShard.SysLocksTable().ApplyLocks();
        DataShard.SubscribeNewLocks(ctx);
        Pipeline.AddCommittingOp(op);

        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    void Complete(TOperation::TPtr, const TActorContext&) override {
    }
};

THolder<TExecutionUnit> CreateExecuteCommitWritesTxUnit(TDataShard& self, TPipeline& pipeline) {
    return THolder(new TExecuteCommitWritesTxUnit(self, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
