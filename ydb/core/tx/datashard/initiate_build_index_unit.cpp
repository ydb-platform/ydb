#include "datashard_impl.h"
#include "build_index/build_kind.h"
#include "datashard_locks_db.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

namespace NKikimr {
namespace NDataShard {

class TInitiateBuildIndexUnit : public TExecutionUnit {
    THolder<TEvChangeExchange::TEvAddSender> AddSender;

public:
    TInitiateBuildIndexUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::InitiateBuildIndex, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSchemeTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        auto& schemeTx = tx->GetSchemeTx();
        if (!schemeTx.HasInitiateBuildIndex()) {
            return EExecutionStatus::Executed;
        }

        const auto& params = schemeTx.GetInitiateBuildIndex();

        const auto pathId = TPathId::FromProto(params.GetPathId());
        Y_ENSURE(pathId.OwnerId == DataShard.GetPathOwnerId());

        const auto kind = GetBuildKind(params);
        Y_ENSURE(kind != EBuildKind::Invalid);
        const bool generated = kind == EBuildKind::StoredColumn;
        const auto version = params.GetTableSchemaVersion();
        Y_ENSURE(version);
        Y_ENSURE(tx->GetStep());

        TUserTable::TPtr tableInfo;
        if (params.HasIndexDescription()) {
            const auto& indexDesc = params.GetIndexDescription();

            if (indexDesc.GetType() == NKikimrSchemeOp::EIndexType::EIndexTypeGlobalAsync) {
                auto indexPathId = TPathId(indexDesc.GetPathOwnerId(), indexDesc.GetLocalPathId());
                AddSender.Reset(new TEvChangeExchange::TEvAddSender(
                    pathId, indexPathId, TEvChangeExchange::TAsyncIndexSender{}
                ));
            }

            tableInfo = DataShard.AlterTableAddIndex(ctx, txc, pathId, version, indexDesc);
        } else if (generated) {
            tableInfo = DataShard.AlterTableSchemaVersion(ctx, txc, pathId, version, false);
            tableInfo->InitiateGeneratedColumnBuild(params.GetBuildColumnIds(0), params.GetBuildIndexId());
            NIceDb::TNiceDb db(txc.DB);
            DataShard.PersistUserTable(db, pathId.LocalPathId, *tableInfo);
        } else {
            tableInfo = DataShard.AlterTableSchemaVersion(ctx, txc, pathId, version);
        }

        Y_ENSURE(tableInfo);
        TDataShardLocksDb locksDb(DataShard, txc);
        DataShard.ReplaceUserTable(pathId, tableInfo, locksDb);

        if (tableInfo->NeedSchemaSnapshots()) {
            DataShard.AddSchemaSnapshot(pathId, version, op->GetStep(), op->GetTxId(), txc, ctx);
        }

        if (!generated) {
            const TSnapshotKey key(pathId, tx->GetStep(), tx->GetTxId());
            const ui64 flags = TSnapshot::FlagScheme;

            DataShard.GetSnapshotManager().AddSnapshot(
                txc.DB, key, params.GetSnapshotName(), flags, TDuration::Zero());
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());

        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr, const TActorContext& ctx) override {
        if (AddSender) {
            ctx.Send(DataShard.GetChangeSender(), AddSender.Release());
        }
    }
};

THolder<TExecutionUnit> CreateInitiateBuildIndexUnit(
    TDataShard& dataShard,
    TPipeline& pipeline)
{
    return THolder(new TInitiateBuildIndexUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
