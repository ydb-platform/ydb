#include "schemeshard__operation_backup_restore_common.h"
#include "schemeshard_billing_helpers.h"
#include "schemeshard_export_flow_proposals.h"

#include <ydb/library/table_digest/aggregate.h>

namespace NKikimr {
namespace NSchemeShard {

namespace {

TMaybe<std::pair<TExportInfo::TPtr, ui32>> FindExportBackupItem(
    TSchemeShard* ss,
    TTxId backupTxId) {
    const auto route = ss->TxIdToExport.find(backupTxId);
    if (route == ss->TxIdToExport.end()) {
        return Nothing();
    }
    const auto [exportId, itemIdx] = route->second;
    auto info = ss->Exports.Value(exportId, nullptr);
    if (!info
        || (info->Kind != TExportInfo::EKind::S3 && info->Kind != TExportInfo::EKind::FS)
        || itemIdx >= info->Items.size()) {
        return Nothing();
    }
    return std::pair(std::move(info), itemIdx);
}

bool MatchesExportBackupKind(const TExportInfo& info, const NKikimrSchemeOp::TBackupTask& backup) {
    return (info.Kind == TExportInfo::EKind::S3 && backup.HasS3Settings())
        || (info.Kind == TExportInfo::EKind::FS && backup.HasFSSettings());
}

bool PrepareExportBackup(
    TTxId backupTxId,
    NKikimrSchemeOp::TBackupTask& backup,
    TOperationContext& context) {
    const auto exportItem = FindExportBackupItem(context.SS, backupTxId);
    if (!exportItem) {
        return true;
    }
    const auto& [info, itemIdx] = *exportItem;
    auto& item = info->Items.at(itemIdx);
    if (item.WaitTxId != backupTxId || !MatchesExportBackupKind(*info, backup)) {
        return true;
    }
    if (!info->IsWorking() || item.Issue) {
        return false;
    }

    const bool computeChecksum = info->ShouldComputeTableChecksum(itemIdx);
    if (const auto error = RestoreExportBackupEncoding(*info, itemIdx, backup); error) {
        const TStringBuf message = computeChecksum ? "Cannot prepare table checksum backup: "
                                                   : "Cannot prepare backup encoding: ";
        item.Issue = TStringBuilder() << message << error;
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistExportItemState(db, *info, itemIdx);
        return false;
    }

    if (computeChecksum) {
        backup.SetComputeTableChecksum(true);
    }
    return true;
}

TMaybe<std::pair<TExportInfo::TPtr, ui32>>
FindActiveChecksumExportItem(TSchemeShard* ss, TTxId backupTxId, const TTxState& txState) {
    auto exportItem = FindExportBackupItem(ss, backupTxId);
    if (txState.Cancel
        || !exportItem
        || !exportItem->first->ShouldComputeTableChecksum(exportItem->second)
        || exportItem->first->Items.at(exportItem->second).WaitTxId != backupTxId
        || !exportItem->first->IsWorking()
        || exportItem->first->Items.at(exportItem->second).Issue) {
        return Nothing();
    }
    return exportItem;
}

} // namespace

struct TBackup {
    static constexpr TStringBuf Name() {
        return "TBackup";
    }

    static constexpr bool NeedSnapshotTime() {
        return true;
    }

    static bool HasTask(const TTxTransaction& tx) {
        return tx.HasBackup();
    }

    static TString GetTableName(const TTxTransaction& tx) {
        return tx.GetBackup().GetTableName();
    }

    static void ProposeTx(const TOperationId& opId, TTxState& txState, TOperationContext& context, TVirtualTimestamp snapshotTime) {
        const auto& pathId = txState.TargetPathId;
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        if (sourcePath->IsColumnTable()) {
            return ProposeColumnTableTx(opId, txState, context, snapshotTime);
        } else {
            return ProposeTableTx(opId, txState, context, snapshotTime);
        }
    }

    static void ProposeColumnTableTx(const TOperationId& opId, TTxState& txState, TOperationContext& context, TVirtualTimestamp snapshotTime) {
        const auto& pathId = txState.TargetPathId;
        Y_ABORT_UNLESS(context.SS->ColumnTables.contains(pathId));
        auto table = context.SS->ColumnTables.at(pathId);
        NKikimrSchemeOp::TBackupTask backup = table->BackupSettings;
        if (backup.HasS3Settings() && !PrepareExportBackup(opId.GetTxId(), backup, context)) {
            // Let ColumnShard report the failed backup without creating an uploader.
            backup.Clear();
        }
        // Derive this on every proposal, including after a SchemeShard restart.
        backup.SetSourceDatabase(TPath::Init(pathId, context.SS).GetDomainPathString());
        backup.SetSnapshotStep(snapshotTime.Step);
        backup.SetSnapshotTxId(snapshotTime.TxId);

        const auto seqNo = context.SS->StartRound(txState);
        for (ui32 i = 0; i < txState.Shards.size(); ++i) {
            auto idx = txState.Shards[i].Idx;
            auto columnShardId = context.SS->ShardInfos[idx].TabletID;

            LOG_DEBUG_S(context.Ctx, NKikimrServices::FLAT_TX_SCHEMESHARD,
                        "Propose backup"
                            << " to columnshard " << columnShardId
                            << " txid " <<  opId
                            << " at schemeshard " << context.SS->SelfTabletId());

            NKikimrTxColumnShard::TBackupTxBody txBodyBackup;
            *txBodyBackup.MutableBackupTask() = backup;
            txBodyBackup.MutableBackupTask()->SetTableId(pathId.LocalPathId);
            txBodyBackup.MutableBackupTask()->SetShardNum(i);
            auto event = context.SS->MakeColumnShardProposal(pathId, opId, seqNo, txBodyBackup.SerializeAsString(), context.Ctx, NKikimrTxColumnShard::TX_KIND_BACKUP);
            context.OnComplete.BindMsgToPipe(opId, columnShardId, idx, event.Release());

            backup.ClearTable();
            backup.ClearChangefeedUnderlyingTopics();
        }
    }

    static void ProposeTableTx(const TOperationId& opId, TTxState& txState, TOperationContext& context, TVirtualTimestamp snapshotTime) {
        const auto& pathId = txState.TargetPathId;
        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        TTableInfo::TPtr table = context.SS->Tables.at(pathId);
        NKikimrSchemeOp::TBackupTask backup = table->BackupSettings;
        backup.SetSnapshotStep(snapshotTime.Step);
        backup.SetSnapshotTxId(snapshotTime.TxId);
        backup.ClearComputeTableChecksum();
        if (!txState.Cancel && !PrepareExportBackup(opId.GetTxId(), backup, context)) {
            txState.Cancel = true;
            NIceDb::TNiceDb db(context.GetDB());
            context.SS->PersistCancelTx(db, opId, txState);
        }

        // Cancelled row backups still need shard proposals to finish without uploads
        const auto* task =
            txState.Cancel ? &NKikimrSchemeOp::TBackupTask::default_instance() : &backup;
        const auto seqNo = context.SS->StartRound(txState);
        for (ui32 i = 0; i < txState.Shards.size(); ++i) {
            auto idx = txState.Shards[i].Idx;
            auto datashardId = context.SS->ShardInfos[idx].TabletID;

            LOG_DEBUG_S(context.Ctx, NKikimrServices::FLAT_TX_SCHEMESHARD,
                        "Propose backup"
                            << " to datashard " << datashardId
                            << " txid " <<  opId
                            << " at schemeshard " << context.SS->SelfTabletId());

            const auto txBody = context.SS->FillBackupTxBody(pathId, *task, i, seqNo);
            auto event = context.SS->MakeDataShardProposal(pathId, opId, txBody, context.Ctx);
            context.OnComplete.BindMsgToPipe(opId, datashardId, idx, event.Release());

            backup.ClearTable();
            backup.ClearChangefeedUnderlyingTopics();
            backup.ClearIndexExportPrefixes();
        }
    }

    static ui64 RequestUnits(ui64 bytes, ui64 rows) {
        Y_UNUSED(rows);
        return TRUCalculator::ReadTable(bytes);
    }

    static TMaybe<TStringBuf> GetExpectedDigestAlgorithm(
        const TOperationId& opId,
        const TTxState& txState,
        TSchemeShard* ss) {
        if (FindActiveChecksumExportItem(ss, opId.GetTxId(), txState)) {
            return NYql::NDigest::GetAlgorithmName(NYql::NDigest::EAlgorithm::CityHash64);
        }
        return Nothing();
    }

    static void Finish(const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        const auto& pathId = txState.TargetPathId;
        const TPath sourcePath = TPath::Init(pathId, context.SS);
        if (sourcePath->IsColumnTable()) {
            return FinishColumnTable(opId, txState, context);
        } else {
            return FinishTable(opId, txState, context);
        }
    }

    static void FinishColumnTable(const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        if (txState.TxType != TTxState::TxBackup) {
            return;
        }

        Y_ABORT_UNLESS(TAppData::TimeProvider.Get() != nullptr);
        const ui64 ts = TAppData::TimeProvider->Now().Seconds();

        Y_ABORT_UNLESS(context.SS->ColumnTables.contains(txState.TargetPathId));
        auto table = context.SS->ColumnTables.at(txState.TargetPathId);

        auto& backupInfo = table.GetPtr()->BackupHistory[opId.GetTxId()];

        backupInfo.StartDateTime = txState.StartTime.Seconds();
        backupInfo.CompletionDateTime = ts;
        backupInfo.TotalShardCount = table->GetColumnShards().size();
        backupInfo.SuccessShardCount = CountIf(txState.ShardStatuses, [](const auto& kv) {
            return kv.second.Success;
        });
        backupInfo.ShardStatuses = std::move(txState.ShardStatuses);
        backupInfo.DataTotalSize = txState.DataTotalSize;

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistCompletedBackup(db, opId.GetTxId(), txState, backupInfo);
    }

    static void FinishTable(const TOperationId& opId, TTxState& txState, TOperationContext& context) {
        if (txState.TxType != TTxState::TxBackup) {
            return;
        }

        Y_ABORT_UNLESS(TAppData::TimeProvider.Get() != nullptr);
        const ui64 ts = TAppData::TimeProvider->Now().Seconds();

        Y_ABORT_UNLESS(context.SS->Tables.contains(txState.TargetPathId));
        TTableInfo::TPtr table = context.SS->Tables[txState.TargetPathId];

        auto& backupInfo = table->BackupHistory[opId.GetTxId()];

        backupInfo.StartDateTime = txState.StartTime.Seconds();
        backupInfo.CompletionDateTime = ts;
        backupInfo.TotalShardCount = table->GetPartitions().size();
        backupInfo.SuccessShardCount = CountIf(txState.ShardStatuses, [](const auto& kv) {
            return kv.second.Success;
        });
        backupInfo.ShardStatuses = std::move(txState.ShardStatuses);
        backupInfo.DataTotalSize = txState.DataTotalSize;

        NIceDb::TNiceDb db(context.GetDB());
        const auto exportItem = FindActiveChecksumExportItem(context.SS, opId.GetTxId(), txState);
        if (exportItem && backupInfo.SuccessShardCount == backupInfo.TotalShardCount) {
            try {
                const auto algorithm =
                    NYql::NDigest::GetAlgorithmName(NYql::NDigest::EAlgorithm::CityHash64);
                backupInfo.TableDigest =
                    backupInfo.GetMergedTableDigest(algorithm, false).Serialize();
            } catch (const std::exception& e) {
                const auto& [info, itemIdx] = *exportItem;
                info->Items.at(itemIdx).Issue =
                    TStringBuilder() << "cannot merge table checksum: " << e.what();
                context.SS->PersistExportItemState(db, *info, itemIdx);
            }
        }
        context.SS->PersistCompletedBackup(db, opId.GetTxId(), txState, backupInfo);
    }

    static void PersistTask(const TPathId& pathId, const TTxTransaction& tx, TOperationContext& context) {
        const TPath path = TPath::Init(pathId, context.SS);
        if (path->IsColumnTable()) {
            return PersistColumnTableTask(pathId, tx, context);
        } else {
            return PersistTableTask(pathId, tx, context);
        }
    }

    static void PersistColumnTableTask(const TPathId& pathId, const TTxTransaction& tx, TOperationContext& context) {
        Y_ABORT_UNLESS(context.SS->ColumnTables.contains(pathId));
        auto table = context.SS->ColumnTables.at(pathId);

        table.GetPtr()->BackupSettings = tx.GetBackup();

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistBackupSettings(db, pathId, tx.GetBackup());
        if (tx.GetBackup().HasS3Settings()) {
            PersistExportBackupTxId(pathId, tx, context, db);
        }
    }

    static void PersistTableTask(const TPathId& pathId, const TTxTransaction& tx, TOperationContext& context) {
        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        TTableInfo::TPtr table = context.SS->Tables.at(pathId);

        table->BackupSettings = tx.GetBackup();

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistBackupSettings(db, pathId, table->BackupSettings);
        PersistExportBackupTxId(pathId, tx, context, db);
    }

    static void PersistExportBackupTxId(
        const TPathId& pathId,
        const TTxTransaction& tx,
        TOperationContext& context,
        NIceDb::TNiceDb& db) {
        const auto& backup = tx.GetBackup();
        if (!tx.GetInternal()
            || (!backup.GetComputeTableChecksum()
                && !backup.HasCompression()
                && !backup.HasEncryptionSettings())) {
            return;
        }
        // Save WaitTxId with the backup task in case SchemeShard reboots before OnModifyResult.
        const auto backupTxId = context.SS->PathsById.at(pathId)->LastTxId;
        const auto exportItem = FindExportBackupItem(context.SS, backupTxId);
        if (!exportItem || !MatchesExportBackupKind(*exportItem->first, backup)) {
            return;
        }
        const auto& [info, itemIdx] = *exportItem;
        auto& item = info->Items.at(itemIdx);
        if (item.WaitTxId != InvalidTxId) {
            return;
        }
        item.WaitTxId = backupTxId;
        context.SS->PersistExportItemState(db, *info, itemIdx);
    }

    static void PersistDone(const TPathId& pathId, TOperationContext& context) {
        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistBackupDone(db, pathId);
    }

    static bool NeedToBill(const TPathId& pathId, TOperationContext& context) {
        if (context.SS->ColumnTables.contains(pathId)) {
            auto table = context.SS->ColumnTables.at(pathId);
            return table->BackupSettings.GetNeedToBill();
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        auto table = context.SS->Tables.at(pathId);
        return table->BackupSettings.GetNeedToBill();
    }
};

ISubOperation::TPtr CreateBackup(TOperationId id, const TTxTransaction& tx) {
    return new TBackupRestoreOperationBase<TBackup, TEvDataShard::TEvCancelBackup>(
        TTxState::TxBackup, TPathElement::EPathState::EPathStateBackup, id, tx
    );
}

ISubOperation::TPtr CreateBackup(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return new TBackupRestoreOperationBase<TBackup, TEvDataShard::TEvCancelBackup>(
        TTxState::TxBackup, TPathElement::EPathState::EPathStateBackup, id, state
    );
}

}
}
