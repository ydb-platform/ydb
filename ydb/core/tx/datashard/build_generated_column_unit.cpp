#include "datashard_impl.h"
#include "cdc_schema_change.h"
#include "datashard_locks_db.h"
#include "execution_unit_ctors.h"

namespace NKikimr::NDataShard {

class TBuildGeneratedColumnUnit : public TExecutionUnit {
    using EPhase = TUserTable::EColumnBuildPhase;

public:
    TBuildGeneratedColumnUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::BuildGeneratedColumn, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSchemeTx());
        const auto* tx = dynamic_cast<const TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        const auto& schemeTx = tx->GetSchemeTx();
        if (schemeTx.HasInitiateBuildGeneratedColumn()) {
            Apply(op, txc, ctx, schemeTx.GetInitiateBuildGeneratedColumn(), EPhase::Initiate);
        } else if (schemeTx.HasFinalizeBuildGeneratedColumn()) {
            Apply(op, txc, ctx, schemeTx.GetFinalizeBuildGeneratedColumn(), EPhase::Finalize);
        } else {
            return EExecutionStatus::Executed;
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());
        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr op, const TActorContext&) override {
        DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()));
    }

private:
    void Apply(const TOperation::TPtr& op, TTransactionContext& txc, const TActorContext& ctx,
        const auto& build, EPhase phase)
    {
        const auto pathId = TPathId::FromProto(build.GetPathId());
        const auto version = build.GetTableSchemaVersion();
        Y_ENSURE(version);
        Y_ENSURE(op->GetStep());
        Y_ENSURE(build.BuildColumnIdsSize() == 1);
        const auto columnId = build.GetBuildColumnIds(0);
        const auto buildId = build.GetBuildIndexId();

        auto table = DataShard.AlterTableSchemaVersion(ctx, txc, pathId, version, false);
        if (phase == EPhase::Initiate) {
            table->InitiateGeneratedColumnBuild(columnId, buildId);
        } else {
            Y_ENSURE(table->PublishGeneratedColumn(columnId, buildId),
                "Cannot publish generated column " << columnId << " for build " << buildId << " on table " << pathId);
        }

        NIceDb::TNiceDb db(txc.DB);
        DataShard.PersistUserTable(db, pathId.LocalPathId, *table);
        TDataShardLocksDb locksDb(DataShard, txc);
        DataShard.ReplaceUserTable(pathId, table, locksDb);

        if (table->NeedSchemaSnapshots()) {
            DataShard.AddSchemaSnapshot(pathId, version, op->GetStep(), op->GetTxId(), txc, ctx);
        }

        if (phase == EPhase::Finalize) {
            PersistCdcSchemaChange(DataShard, txc, op, pathId, *table);
            DataShard.CleanupGeneratedColumnScan(txc, table->LocalTid, buildId);
        }
    }
};

THolder<TExecutionUnit> CreateBuildGeneratedColumnUnit(TDataShard& dataShard, TPipeline& pipeline) {
    return THolder(new TBuildGeneratedColumnUnit(dataShard, pipeline));
}

} // namespace NKikimr::NDataShard
