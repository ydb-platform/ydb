#include "schemeshard__operation_backup_restore_common.h"
#include "schemeshard_billing_helpers.h"
#include "schemeshard_export_flow_proposals.h"

#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/library/table_digest/aggregate.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

namespace {

// A feed covers the exported data only if it existed when that data was read. The boundary is the
// copy's creation, which holds only for the copy an export makes: a direct backup scans a live
// table long after it was created, and judging against that would refuse feeds the backup is in
// fact covered by. Derived on every proposal, as BackupSettings persists none of these fields.
void AddCoveringFeed(google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TAsyncReplicationFeed>& out,
        const NKikimrSchemeOp::TCdcStreamDescription& stream, const TVirtualTimestamp& snapshot,
        TOperationContext& context)
{
    // A disabled stream generates no change records, so it covers nothing.
    if (stream.GetState() == NKikimrSchemeOp::ECdcStreamStateDisabled) {
        return;
    }
    const bool isReplicationFeed = AnyOf(stream.GetUserAttributes(), [](const auto& attr) {
        return attr.GetKey() == NBackup::ASYNC_REPLICATION_ATTRIBUTE;
    });
    if (!isReplicationFeed) {
        return;
    }
    const auto* path = context.SS->PathsById.FindPtr(TPathId::FromProto(stream.GetPathId()));
    if (!path) {
        return;
    }
    const auto created = TVirtualTimestamp((*path)->StepCreated, (*path)->CreateTxId);
    // Not yet committed, so it cannot predate the copy.
    if (created.Empty() || snapshot < created) {
        return;
    }
    auto& feed = *out.Add();
    feed.SetName(stream.GetName());
    feed.SetCreateStep(created.Step);
    feed.SetCreateTxId(created.TxId);
}

// Exported index implementation tables share the parent's consistent copy, so the same boundary
// applies. Async indexes are not exported, so they get no entry.
void FillIndexAsyncReplicationFeeds(NKikimrSchemeOp::TBackupTask& backup, const TVirtualTimestamp& snapshot,
        TOperationContext& context)
{
    const auto& self = backup.GetTable().GetSelf();
    const auto* source = context.SS->PathsById.FindPtr(TPathId(self.GetSchemeshardId(), self.GetPathId()));
    if (!source) {
        return;
    }

    for (const auto& [indexName, indexPathId] : (*source)->GetChildren()) {
        const auto* index = context.SS->PathsById.FindPtr(indexPathId);
        if (!index || (*index)->Dropped() || !(*index)->IsTableIndex()) {
            continue;
        }
        const auto* indexInfo = context.SS->Indexes.FindPtr(indexPathId);
        if (!indexInfo || (*indexInfo)->Type == NKikimrSchemeOp::EIndexTypeGlobalAsync) {
            continue;
        }

        for (const auto& [implName, implPathId] : (*index)->GetChildren()) {
            const auto* impl = context.SS->PathsById.FindPtr(implPathId);
            if (!impl || (*impl)->Dropped()) {
                continue;
            }
            auto& entry = *backup.AddIndexAsyncReplicationFeeds();
            entry.SetImplTablePrefix(TStringBuilder() << indexName << "/" << implName);

            for (const auto& [streamName, streamPathId] : (*impl)->GetChildren()) {
                const auto* streamPath = context.SS->PathsById.FindPtr(streamPathId);
                const auto* streamInfo = context.SS->CdcStreams.FindPtr(streamPathId);
                if (!streamPath || (*streamPath)->Dropped() || !(*streamPath)->IsCdcStream() || !streamInfo) {
                    continue;
                }
                NKikimrSchemeOp::TCdcStreamDescription stream;
                context.SS->DescribeCdcStream(streamPathId, streamName, *streamInfo, stream);
                AddCoveringFeed(*entry.MutableFeeds(), stream, snapshot, context);
            }
        }
    }
}

void FillAsyncReplicationFeeds(NKikimrSchemeOp::TBackupTask& backup, const TPath& targetPath,
        const TTableInfo& table, TOperationContext& context)
{
    backup.ClearAsyncReplicationFeeds();
    backup.ClearAsyncReplicationFeedsKnown();
    backup.ClearIndexAsyncReplicationFeeds();

    const auto snapshot = TVirtualTimestamp(
        targetPath.Base()->StepCreated, targetPath.Base()->CreateTxId);
    if (!table.IsBackup || !snapshot) {
        return;
    }

    backup.SetAsyncReplicationFeedsKnown(true);
    for (const auto& stream : backup.GetTable().GetTable().GetCdcStreams()) {
        AddCoveringFeed(*backup.MutableAsyncReplicationFeeds(), stream, snapshot, context);
    }
    FillIndexAsyncReplicationFeeds(backup, snapshot, context);
}

TMaybe<std::pair<TExportInfo::TPtr, ui32>> FindExportBackupItem(
    TSchemeShard* ss,
    TTxId backupTxId)
{
    const auto route = ss->TxIdToExport.find(backupTxId);
    if (route == ss->TxIdToExport.end()) {
        return Nothing();
    }
    const auto [exportId, itemIdx] = route->second;
    auto info = ss->Exports.Value(exportId, nullptr);
    if (!info
        || (info->Kind != TExportInfo::EKind::S3 && info->Kind != TExportInfo::EKind::FS)
        || itemIdx >= info->Items.size())
    {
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
    TOperationContext& context)
{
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
        const TStringBuf message = computeChecksum
            ? "Cannot prepare table checksum backup: "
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

TMaybe<std::pair<TExportInfo::TPtr, ui32>> FindActiveChecksumExportItem(
    TSchemeShard* ss,
    TTxId backupTxId,
    const TTxState& txState)
{
    auto exportItem = FindExportBackupItem(ss, backupTxId);
    if (txState.Cancel
        || !exportItem
        || !exportItem->first->ShouldComputeTableChecksum(exportItem->second)
        || exportItem->first->Items.at(exportItem->second).WaitTxId != backupTxId
        || !exportItem->first->IsWorking()
        || exportItem->first->Items.at(exportItem->second).Issue)
    {
        return Nothing();
    }
    return exportItem;
}

} // namespace

struct TBackup {
    static constexpr const char* Name() {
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
        if (txState.Cancel || (backup.HasS3Settings() && !PrepareExportBackup(opId.GetTxId(), backup, context))) {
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

            YDB_LOG_DEBUG_CTX(context.Ctx, "Propose backup to columnshard",
                {"columnShard", columnShardId},
                {"operationId", opId},
                {"schemeshard", context.SS->SelfTabletId()},
            );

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
        const TPath targetPath = TPath::Init(pathId, context.SS);
        backup.SetSourceDatabase(targetPath.GetDomainPathString());
        backup.SetSnapshotStep(snapshotTime.Step);
        backup.SetSnapshotTxId(snapshotTime.TxId);
        FillAsyncReplicationFeeds(backup, targetPath, *table, context);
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

            YDB_LOG_DEBUG_CTX(context.Ctx, "Propose backup to datashard",
                {"datashard", datashardId},
                {"operationId", opId},
                {"schemeshard", context.SS->SelfTabletId()},
            );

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
        TSchemeShard* ss)
    {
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
        TTableInfo::TPtr table = context.SS->Tables.at(txState.TargetPathId);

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
        NIceDb::TNiceDb& db)
    {
        const auto& backup = tx.GetBackup();
        if (!tx.GetInternal()) {
            return;
        }
        const auto backupTxId = context.SS->PathsById.at(pathId)->LastTxId;
        const auto exportItem = FindExportBackupItem(context.SS, backupTxId);
        if (!exportItem || !MatchesExportBackupKind(*exportItem->first, backup)) {
            return;
        }
        const auto& [info, itemIdx] = *exportItem;
        // A delayed proposal can arrive during Forget. Persist cancellation
        // with the task, before a reboot can lose the in-memory export route.
        if (info->IsFinished() || info->IsDropping() || info->IsAutoDropping()) {
            const TOperationId opId(backupTxId, FirstSubTxId);
            auto& state = context.SS->TxInFlight.at(opId);
            state.Cancel = true;
            context.SS->PersistCancelTx(db, opId, state);
            return;
        }
        // Save WaitTxId with the backup task in case SchemeShard reboots before OnModifyResult.
        if (!backup.GetComputeTableChecksum() && !backup.HasCompression() && !backup.HasEncryptionSettings()) {
            return;
        }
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

#undef YDB_LOG_THIS_FILE_COMPONENT
