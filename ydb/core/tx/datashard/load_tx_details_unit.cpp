#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/datashard/hnsw_index/hnsw_index_build_unit.h>

namespace NKikimr {
namespace NDataShard {

class TLoadTxDetailsUnit : public TExecutionUnit {
public:
    TLoadTxDetailsUnit(TDataShard &dataShard,
                       TPipeline &pipeline);
    ~TLoadTxDetailsUnit() override;

    bool IsReadyToExecute(TOperation::TPtr op) const override;
    EExecutionStatus Execute(TOperation::TPtr op,
                             TTransactionContext &txc,
                             const TActorContext &ctx) override;
    void Complete(TOperation::TPtr op,
                  const TActorContext &ctx) override;

private:
};

TLoadTxDetailsUnit::TLoadTxDetailsUnit(TDataShard &dataShard,
                                       TPipeline &pipeline)
    : TExecutionUnit(EExecutionUnitKind::LoadTxDetails, true, dataShard, pipeline)
{
}

TLoadTxDetailsUnit::~TLoadTxDetailsUnit()
{
}

bool TLoadTxDetailsUnit::IsReadyToExecute(TOperation::TPtr) const
{
    return true;
}

EExecutionStatus TLoadTxDetailsUnit::Execute(TOperation::TPtr op,
                                             TTransactionContext &txc,
                                             const TActorContext &ctx)
{
    TActiveTransaction::TPtr tx = dynamic_cast<TActiveTransaction*>(op.Get());
    Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

    if (!Pipeline.LoadTxDetails(txc, ctx, tx, tx->GetUserCtx()))
        return EExecutionStatus::Restart;

    if (tx->IsSchemeTx() && tx->GetSchemeTx().HasSetDatabaseReadOnly()) {
        tx->RewriteExecutionPlan({EExecutionUnitKind::BuildAndWaitDependencies,
            EExecutionUnitKind::SetDatabaseReadOnly, EExecutionUnitKind::CompleteOperation,
            EExecutionUnitKind::CompletedOperations});
        return EExecutionStatus::Executed;
    }

    if (tx->IsSchemeTx() && AppData()->FeatureFlags.GetEnableHnswIndex()
            && tx->GetSchemeTx().HasAlterTable()) {
        const auto& alter = tx->GetSchemeTx().GetAlterTable();
        const auto tableId = alter.HasPathId() ? alter.GetPathId().GetLocalId() : alter.GetId_Deprecated();
        const auto table = DataShard.GetUserTables().find(tableId);
        if (table != DataShard.GetUserTables().end() && table->second->ShadowTid) {
            AddHnswIndexBuildToExecutionPlan(*tx, !table->second->HnswIndexes.empty());
        }
    }

    return EExecutionStatus::Executed;
}

void TLoadTxDetailsUnit::Complete(TOperation::TPtr,
                                  const TActorContext &)
{
}

THolder<TExecutionUnit> CreateLoadTxDetailsUnit(TDataShard &dataShard,
                                                TPipeline &pipeline)
{
    return MakeHolder<TLoadTxDetailsUnit>(dataShard, pipeline);
}

} // namespace NDataShard
} // namespace NKikimr
