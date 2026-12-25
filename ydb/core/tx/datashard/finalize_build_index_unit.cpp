#include "datashard_impl.h"
#include "cdc_schema_change.h"
#include "datashard_locks_db.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

namespace NKikimr {
namespace NDataShard {

class TFinalizeBuildIndexUnit : public TExecutionUnit {
    THolder<TEvChangeExchange::TEvRemoveSender> RemoveSender;

public:
    TFinalizeBuildIndexUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::FinalizeBuildIndex, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSchemeTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        auto& schemeTx = tx->GetSchemeTx();
        if (!schemeTx.HasFinalizeBuildIndex()) {
            return EExecutionStatus::Executed;
        }

        const auto& params = schemeTx.GetFinalizeBuildIndex();

        const auto pathId = TPathId::FromProto(params.GetPathId());
        Y_ENSURE(pathId.OwnerId == DataShard.GetPathOwnerId());

        const auto version = params.GetTableSchemaVersion();
        Y_ENSURE(version);

        const auto columnId = params.GetBuildColumnId();
        const auto& outcome = params.GetOutcome();
        NIceDb::TNiceDb db(txc.DB);
        TUserTable::TPtr tableInfo;
        bool publishSchemaForCdc = false;
        if (!columnId && outcome.HasApply()) {
            const auto indexPathId = TPathId::FromProto(outcome.GetApply().GetIndexPathId());

            const auto oldTable = DataShard.FindUserTable(pathId);
            if (const auto it = oldTable->Indexes.find(indexPathId); it != oldTable->Indexes.end()) {
                publishSchemaForCdc = it->second.State != NKikimrSchemeOp::EIndexStateReady;
            }

            tableInfo = DataShard.AlterTableSwitchIndexState(ctx, txc, pathId, version, indexPathId, NKikimrSchemeOp::EIndexStateReady);
        } else if (!columnId && outcome.HasCancel()) {
            const auto indexPathId = TPathId::FromProto(outcome.GetCancel().GetIndexPathId());

            const auto& userTables = DataShard.GetUserTables();
            Y_ENSURE(userTables.contains(pathId.LocalPathId));
            userTables.at(pathId.LocalPathId)->ForAsyncIndex(indexPathId, [&](const auto&) {
                RemoveSender.Reset(new TEvChangeExchange::TEvRemoveSender(indexPathId));
            });

            tableInfo = DataShard.AlterTableDropIndex(ctx, txc, pathId, version, indexPathId);
        } else {
            tableInfo = DataShard.AlterTableSchemaVersion(ctx, txc, pathId, version, false);
            if (!columnId) {
                publishSchemaForCdc = tableInfo->FinishColumnBuilding();
            } else if (outcome.HasApply()) {
                publishSchemaForCdc = tableInfo->PublishGeneratedColumn(columnId, params.GetBuildIndexId());
            } else {
                tableInfo->FinishGeneratedColumnCancellation(columnId, params.GetBuildIndexId());
            }
            DataShard.PersistUserTable(db, pathId.LocalPathId, *tableInfo);
        }

        Y_ENSURE(tableInfo);
        TDataShardLocksDb locksDb(DataShard, txc);
        DataShard.ReplaceUserTable(pathId, tableInfo, locksDb);

        if (tableInfo->NeedSchemaSnapshots()) {
            DataShard.AddSchemaSnapshot(pathId, version, op->GetStep(), op->GetTxId(), txc, ctx);
        }

        if (publishSchemaForCdc) {
            PersistCdcSchemaChange(DataShard, txc, op, pathId, *tableInfo);
        }

        ui64 step = params.GetSnapshotStep();
        ui64 txId = params.GetSnapshotTxId();
        Y_ENSURE(step != 0 || columnId);

        const ui64 buildIndexId = params.GetBuildIndexId();
        // The shared scan slot may belong to another operation.
        auto& scanManager = DataShard.GetScanManager();
        if (const auto* record = scanManager.Find(buildIndexId)) {
            for (auto scanId : record->ScanIds) {
                DataShard.CancelScan(tableInfo->LocalTid, scanId);
            }
            scanManager.Drop(buildIndexId);
        }

        const auto& scans = DataShard.GetBuildIndexScanManager().GetScans();
        if (const auto* info = scans.FindPtr(buildIndexId)) {
            DataShard.GetBuildIndexScanManager().PersistRemove(db, buildIndexId, info->SeqNoGeneration, info->SeqNoRound);
        }
        // A progress transaction can publish its reply after our Execute.
        txc.DB.OnPersistent([&dataShard = DataShard, buildIndexId] {
            dataShard.ClearPendingBuildIndexFinalResponse(buildIndexId);
        });

        if (step) {
            const TSnapshotKey key(pathId, step, txId);
            DataShard.GetSnapshotManager().RemoveSnapshot(txc.DB, key);
        }

        if (params.HasExtraSnapshotTxId() && params.GetExtraSnapshotStep()) {
            const TSnapshotKey extraKey(pathId, params.GetExtraSnapshotStep(), params.GetExtraSnapshotTxId());
            DataShard.GetSnapshotManager().RemoveSnapshot(txc.DB, extraKey);
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());

        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr op, const TActorContext& ctx) override {
        DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()));
        if (RemoveSender) {
            ctx.Send(DataShard.GetChangeSender(), RemoveSender.Release());
        }
    }
};

THolder<TExecutionUnit> CreateFinalizeBuildIndexUnit(
    TDataShard& dataShard,
    TPipeline& pipeline)
{
    return THolder(new TFinalizeBuildIndexUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
