#include "schemeshard__operation_backup_restore_common.h"
#include "schemeshard_billing_helpers.h"
#include "schemeshard_import_flow_proposals.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

namespace {

TMaybe<std::pair<TImportInfo::TPtr, ui32>> FindRestoreImportItem(
    TSchemeShard* ss,
    TTxId restoreTxId,
    const TPathId& pathId)
{
    const auto route = ss->TxIdToImport.find(restoreTxId);
    if (route == ss->TxIdToImport.end()) {
        return Nothing();
    }

    const auto [importId, itemIdx] = route->second;
    auto info = ss->Imports.Value(importId, nullptr);
    if (!info || info->Items.at(itemIdx).DstPathId != pathId) {
        return Nothing();
    }
    return std::pair(std::move(info), itemIdx);
}

} // namespace

struct TRestore {
    static constexpr const char* Name() {
        return "TRestore";
    }

    static constexpr bool NeedSnapshotTime() {
        return false;
    }

    static bool HasTask(const TTxTransaction& tx) {
        return tx.HasRestore();
    }

    static TString GetTableName(const TTxTransaction& tx) {
        return tx.GetRestore().GetTableName();
    }

    static void ProposeTx(const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        const auto& pathId = txState.TargetPathId;
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        if (sourcePath->IsTable()) {
            Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
            TTableInfo::TPtr table = context.SS->Tables.at(pathId);
            return ProposeTableTx(table->RestoreSettings, opId, txState, context);
        } else {
            Y_ABORT_UNLESS(context.SS->ColumnTables.contains(pathId));
            TColumnTableInfo::TPtr table = context.SS->ColumnTables.at(pathId).GetPtr();
            return ProposeTableTx(table->RestoreSettings, opId, txState, context);
        }
    }

    static void ProposeTableTx(const NKikimrSchemeOp::TRestoreTask& restoreSettings, const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        const auto& pathId = txState.TargetPathId;
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        const auto seqNo = context.SS->StartRound(txState);
        for (ui32 i = 0; i < txState.Shards.size(); ++i) {
            const auto& idx = txState.Shards[i].Idx;
            const auto& shardId = context.SS->ShardInfos[idx].TabletID;

            YDB_LOG_DEBUG_CTX(context.Ctx, "Propose restore",
                {"shard", shardId},
                {"operationId", opId},
                {"schemeshard", context.SS->TabletID()},
            );

            auto fillRestoreTask = [&](auto& restore) {
                restore.CopyFrom(restoreSettings);
                restore.SetTableId(pathId.LocalPathId);
                restore.SetShardNum(i);
            };

            if (sourcePath->IsTable()) {
                NKikimrTxDataShard::TFlatSchemeTransaction tx;
                context.SS->FillSeqNo(tx, seqNo);
                auto& restore = *tx.MutableRestore();
                fillRestoreTask(restore);
                auto ev = context.SS->MakeDataShardProposal(pathId, opId, tx.SerializeAsString(), context.Ctx);
                context.OnComplete.BindMsgToPipe(opId, shardId, idx, ev.Release());
            } else {
                NKikimrTxColumnShard::TRestoreTxBody txBodyRestore;
                auto& restore = *txBodyRestore.MutableRestoreTask();
                fillRestoreTask(restore);
                auto ev = context.SS->MakeColumnShardProposal(pathId, opId, seqNo, txBodyRestore.SerializeAsString(), context.Ctx, NKikimrTxColumnShard::TX_KIND_RESTORE);
                context.OnComplete.BindMsgToPipe(opId, shardId, idx, ev.Release());
            }
        }
    }

    static ui64 RequestUnits(ui64 bytes, ui64 rows) {
        return TRUCalculator::BulkUpsert(bytes, rows);
    }

    static TMaybe<TStringBuf> GetExpectedDigestAlgorithm(
        const TOperationId& opId,
        const TTxState& txState,
        TSchemeShard* ss)
    {
        if (!ss->Tables.contains(txState.TargetPathId)) {
            return Nothing();
        }
        const auto importItem = FindRestoreImportItem(ss, opId.GetTxId(), txState.TargetPathId);
        if (!importItem) {
            return Nothing();
        }
        const auto& [info, itemIdx] = *importItem;
        const auto& item = info->Items.at(itemIdx);
        const auto& checksum = item.Metadata.GetTableChecksum();
        if (info->ShouldValidateTableChecksum() && checksum && !checksum->Error) {
            return TStringBuf(checksum->Algorithm);
        }
        return Nothing();
    }

    static void Finish(const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        const auto& pathId = txState.TargetPathId;
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        if (sourcePath->IsTable()) {
            Y_ABORT_UNLESS(context.SS->Tables.contains(txState.TargetPathId));
            TTableInfo::TPtr table = context.SS->Tables.at(txState.TargetPathId);
            return TableFinish(table, opId, txState, context);
        } else {
            Y_ABORT_UNLESS(context.SS->ColumnTables.contains(txState.TargetPathId));
            TColumnTableInfo::TPtr table = context.SS->ColumnTables.at(txState.TargetPathId).GetPtr();
            return TableFinish(table, opId, txState, context);
        }
    }

    template <typename TTableInfo>
    static void TableFinish(const TTableInfo& table, const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        if (txState.TxType != TTxState::TxRestore) {
            return;
        }

        Y_ABORT_UNLESS(TAppData::TimeProvider.Get() != nullptr);
        const ui64 ts = TAppData::TimeProvider->Now().Seconds();

        auto& restoreInfo = table->RestoreHistory[opId.GetTxId()];

        restoreInfo.StartDateTime = txState.StartTime.Seconds();
        restoreInfo.CompletionDateTime = ts;
        restoreInfo.TotalShardCount = table->GetPartitions().size();
        restoreInfo.SuccessShardCount = CountIf(txState.ShardStatuses, [](const auto& kv) {
            return kv.second.Success;
        });
        restoreInfo.ShardStatuses = std::move(txState.ShardStatuses);
        restoreInfo.DataTotalSize = txState.DataTotalSize;

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistCompletedRestore(db, opId.GetTxId(), txState, restoreInfo);

        table->IsRestore = false;
        context.SS->PersistTableIsRestore(db, txState.TargetPathId, table);
    }

    static void PersistTask(const TPathId& pathId, const TTxTransaction& tx, TOperationContext& context) {
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        if (sourcePath->IsTable()) {
            Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
            TTableInfo::TPtr table = context.SS->Tables.at(pathId);
            return PersistTableTask(table, pathId, tx, context);
        } else {
            Y_ABORT_UNLESS(context.SS->ColumnTables.contains(pathId));
            TColumnTableInfo::TPtr table = context.SS->ColumnTables.at(pathId).GetPtr();
            return PersistTableTask(table, pathId, tx, context);
        }
    }

    template <typename TTableInfo>
    static void PersistTableTask(const TTableInfo& table, const TPathId& pathId, const TTxTransaction& tx, TOperationContext& context) {
        const auto& restore = tx.GetRestore();
        table->RestoreSettings = restore;

        NIceDb::TNiceDb db(context.GetDB());

        const auto restoreTxId = context.SS->PathsById.at(pathId)->LastTxId;
        if (const auto importItem = FindRestoreImportItem(context.SS, restoreTxId, pathId)) {
            const auto& [info, itemIdx] = *importItem;
            auto& item = info->Items.at(itemIdx);
            if (item.ValidatedColumns || FindValidatedRestoreParent(*info, item)
                    || (info->ShouldValidateTableChecksum() && item.Metadata.GetTableChecksum())) {
                // Save ownership with the accepted operation in case its reply is lost on reboot.
                item.WaitTxId = restoreTxId;
                context.SS->PersistImportItemState(db, *info, itemIdx);
            }
        }

        db.Table<Schema::RestoreTasks>()
            .Key(pathId.OwnerId, pathId.LocalPathId)
            .Update(NIceDb::TUpdate<Schema::RestoreTasks::Task>(restore.SerializeAsString()));
    }

    static void PersistDone(const TPathId& pathId, TOperationContext& context) {
        NIceDb::TNiceDb db(context.GetDB());
        db.Table<Schema::RestoreTasks>()
            .Key(pathId.OwnerId, pathId.LocalPathId)
            .Delete();
    }

    static bool NeedToBill(const TPathId&, TOperationContext&) {
        return true;
    }
};

ISubOperation::TPtr CreateRestore(TOperationId id, const TTxTransaction& tx) {
    return new TBackupRestoreOperationBase<TRestore, TEvDataShard::TEvCancelRestore>(
        TTxState::TxRestore, TPathElement::EPathState::EPathStateRestore, id, tx
    );
}

ISubOperation::TPtr CreateRestore(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return new TBackupRestoreOperationBase<TRestore, TEvDataShard::TEvCancelRestore>(
        TTxState::TxRestore, TPathElement::EPathState::EPathStateRestore, id, state
    );
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
