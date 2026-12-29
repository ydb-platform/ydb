#include "datashard_impl.h"
#include "build_index/build_kind.h"
#include "cdc_schema_change.h"
#include "datashard_locks_db.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

namespace NKikimr {
namespace NDataShard {

void TDataShard::CleanupBuildIndexScan(ui32 localTid, ui64 buildId, TTransactionContext& txc, bool generated) {
    // STORED has no scheme snapshot. Another operation may already own the shared scan slot.
    if (const auto* record = generated ? ScanManager.Find(buildId) : ScanManager.Get(buildId)) {
        for (auto scanId : record->ScanIds) {
            CancelScan(localTid, scanId);
        }
        ScanManager.Drop(buildId);
    }

    if (const auto* info = BuildIndexScanManager.GetScans().FindPtr(buildId)) {
        NIceDb::TNiceDb db(txc.DB);
        BuildIndexScanManager.PersistRemove(db, buildId, info->SeqNoGeneration, info->SeqNoRound);
    }

    if (generated) {
        // An earlier progress transaction can still publish its reply before this commit.
        txc.DB.OnPersistent([this, buildId] {
            PendingBuildIndexFinalResponses.erase(buildId);
        });
    } else {
        PendingBuildIndexFinalResponses.erase(buildId);
    }
}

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

        const auto kind = GetBuildKind(params);
        Y_ENSURE(kind != EBuildKind::Invalid);
        const bool generated = kind == EBuildKind::StoredColumn;
        const auto& outcome = params.GetOutcome();
        Y_ENSURE(generated || params.GetSnapshotStep() != 0);
        TUserTable::TPtr tableInfo;
        bool schemaChanged = false;
        if (!generated && outcome.HasApply()) {
            const auto indexPathId = TPathId::FromProto(outcome.GetApply().GetIndexPathId());

            const auto oldTable = DataShard.FindUserTable(pathId);
            if (const auto it = oldTable->Indexes.find(indexPathId); it != oldTable->Indexes.end()) {
                schemaChanged = it->second.State != NKikimrSchemeOp::EIndexStateReady;
            }

            tableInfo = DataShard.AlterTableSwitchIndexState(ctx, txc, pathId, version, indexPathId, NKikimrSchemeOp::EIndexStateReady);
        } else if (!generated && outcome.HasCancel()) {
            const auto indexPathId = TPathId::FromProto(outcome.GetCancel().GetIndexPathId());

            const auto& userTables = DataShard.GetUserTables();
            Y_ENSURE(userTables.contains(pathId.LocalPathId));
            userTables.at(pathId.LocalPathId)->ForAsyncIndex(indexPathId, [&](const auto&) {
                RemoveSender.Reset(new TEvChangeExchange::TEvRemoveSender(indexPathId));
            });

            tableInfo = DataShard.AlterTableDropIndex(ctx, txc, pathId, version, indexPathId);
        } else {
            tableInfo = DataShard.AlterTableSchemaVersion(ctx, txc, pathId, version, false);
            if (generated) {
                schemaChanged = tableInfo->PublishGeneratedColumn(params.GetBuildColumnIds(0), params.GetBuildIndexId());
                Y_ENSURE(schemaChanged,
                    "Cannot publish generated column for build " << params.GetBuildIndexId() << " on table " << pathId);
            } else {
                schemaChanged = tableInfo->FinishColumnBuilding();
            }
            NIceDb::TNiceDb db(txc.DB);
            DataShard.PersistUserTable(db, pathId.LocalPathId, *tableInfo);
        }

        Y_ENSURE(tableInfo);
        TDataShardLocksDb locksDb(DataShard, txc);
        DataShard.ReplaceUserTable(pathId, tableInfo, locksDb);

        if (tableInfo->NeedSchemaSnapshots()) {
            DataShard.AddSchemaSnapshot(pathId, version, op->GetStep(), op->GetTxId(), txc, ctx);
        }

        if (schemaChanged) {
            PersistCdcSchemaChange(DataShard, txc, op, pathId, *tableInfo);
        }

        DataShard.CleanupBuildIndexScan(tableInfo->LocalTid, params.GetBuildIndexId(), txc, generated);
        if (!generated) {
            const TSnapshotKey key(pathId, params.GetSnapshotStep(), params.GetSnapshotTxId());
            DataShard.GetSnapshotManager().RemoveSnapshot(txc.DB, key);

            if (params.HasExtraSnapshotTxId() && params.GetExtraSnapshotStep()) {
                const TSnapshotKey extraKey(pathId, params.GetExtraSnapshotStep(), params.GetExtraSnapshotTxId());
                DataShard.GetSnapshotManager().RemoveSnapshot(txc.DB, extraKey);
            }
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
