#include "schemeshard__operation_db_changes.h"

#include "schemeshard_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

void TStorageChanges::Apply(TSchemeShard* ss, NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    NIceDb::TNiceDb db(txc.DB);

    //TODO: paths/other changes could be repeated many times, could it be a problem?

    for (const auto& pId : Paths) {
        ss->PersistPath(db, pId);
    }

    for (const auto& pId : AlterUserAttrs) {
        ss->PersistAlterUserAttributes(db, pId);
    }

    for (const auto& pId : ApplyUserAttrs) {
        ss->ApplyAndPersistUserAttrs(db, pId);
    }

    for (const auto& pId : AlterIndexes) {
        ss->PersistTableIndexAlterData(db, pId);
    }

    for (const auto& pId : Sequences) {
        ss->PersistSequence(db, pId);
    }

    for (const auto& pId : AlterSequences) {
        ss->PersistSequenceAlter(db, pId);
    }

    for (const auto& pathId : Secrets) {
        ss->PersistSecret(db, pathId);
    }

    for (const auto& pathId : AlterSecrets) {
        ss->PersistSecretAlter(db, pathId);
    }

    for (const auto& pId : ApplyIndexes) {
        ss->PersistTableIndex(db, pId);
    }

    for (const auto& pId : AlterCdcStreams) {
        ss->PersistCdcStreamAlterData(db, pId);
    }

    for (const auto& pId : ApplyCdcStreams) {
        ss->PersistCdcStream(db, pId);
    }

    for (const auto& pId : Tables) {
        ss->PersistTable(db, pId);
    }

    for (const auto& pId : ColumnTables) {
        const auto& tableInfo = ss->ColumnTables.GetVerified(pId);
        ss->PersistColumnTable(db, pId, *tableInfo.GetPtr(), /* isAlter */ false);
    }

    for (const auto& pId : ColumnTableAlters) {
        const auto& tableInfo = ss->ColumnTables.GetVerified(pId);
        Y_ABORT_UNLESS(tableInfo->AlterData);
        ss->PersistColumnTableAlter(db, pId, *tableInfo->AlterData);
    }

    for (const auto& pId : ColumnTableAlterRemoves) {
        ss->PersistColumnTableAlterRemove(db, pId);
    }

    for (const auto& [shardIdx, pId, txId] : SharedShards) {
        ss->PersistAddSharedShard(db, shardIdx, pId);
        if (txId != InvalidTxId) {
            ss->PersistSharedShardTx(db, shardIdx, pId, txId);
        }
    }

    for (const auto& [pId, snapshotTxId] : TableSnapshots) {
        ss->PersistSnapshotTable(db, snapshotTxId, pId);
    }

    for (const auto& [pId, lockTxId] : LongLocks) {
        ss->PersistLongLock(db, lockTxId, pId);
    }

    for (const auto& pId : Unlocks) {
        ss->PersistUnLock(db, pId);
    }

    for (const auto& shardIdx : Shards) {
        const TShardInfo& shardInfo = ss->ShardInfos.at(shardIdx);
        const TPathId& pId = shardInfo.PathId;

        ss->PersistShardMapping(db, shardIdx, shardInfo.TabletID, pId, shardInfo.CurrentTxId, shardInfo.TabletType);
        ss->PersistChannelsBinding(db, shardIdx, shardInfo.BindedChannels);

        if (ss->Tables.contains(pId)) {
            auto tableInfo = ss->Tables.at(pId);
            if (tableInfo->PerShardPartitionConfig.contains(shardIdx)) {
                ss->PersistAddTableShardPartitionConfig(db, shardIdx, tableInfo->PerShardPartitionConfig.at(shardIdx));
            }
        }
    }

    for (const auto& opId : TxStates) {
        ss->PersistTxState(db, opId);
    }

    for (const auto& pathId : BackupSettings) {
        const auto* table = ss->Tables.FindPtr(pathId);
        const auto& settings = table ? (*table)->BackupSettings
            : ss->ColumnTables.GetVerified(pathId)->BackupSettings;
        ss->PersistBackupSettings(db, pathId, settings);
    }


    for (const auto& pId : AlterSubDomains) {
        auto subdomainInfo = ss->SubDomains.at(pId);
        ss->PersistSubDomainAlter(db, pId, *subdomainInfo->GetAlter());
    }

    for (const auto& pId : Views) {
        ss->PersistView(db, pId);
    }

    ss->PersistUpdateNextPathId(db);
    ss->PersistUpdateNextShardIdx(db);

    for (const auto& [pathId, shardIdx, pqInfo] : PersQueue) {
        ss->PersistPersQueue(db, pathId, shardIdx, pqInfo);
    }

    for (const auto& [pathId, pqGroup] : PersQueueGroup) {
        ss->PersistPersQueueGroup(db, pathId, pqGroup);
    }

    for (const auto& [pathId, pqGroup] : AddPersQueueGroupAlter) {
        ss->PersistAddPersQueueGroupAlter(db, pathId, pqGroup);
    }

    for (const auto& pId : SysViews) {
        ss->PersistSysView(db, pId);
    }

    for (const auto& [pathId, info] : BackupCollections) {
        ss->PersistBackupCollection(db, pathId, info);
    }

    for (const auto& op : LongIncrementalRestoreOps) {
        ss->PersistLongIncrementalRestoreOp(db, op);
    }

    for (const auto& id : IncrementalBackups) {
        ss->PersistIncrementalBackup(db, id);
    }

    for (const auto& id : FullBackups) {
        ss->PersistFullBackup(db, id);
    }

    for (const auto& pId : StreamingQueries) {
        ss->PersistStreamingQuery(db, pId);
    }

    for (const auto& pId : ExternalDataSources) {
        ss->PersistExternalDataSource(db, pId);
    }

    for (const auto& pId : ExternalTables) {
        ss->PersistExternalTable(db, pId);
    }

    for (const auto& pId : ResourcePools) {
        ss->PersistResourcePool(db, pId);
    }

    for (const auto& pId : TestShardSets) {
        ss->PersistTestShardSet(db, pId);
    }

    TVector<std::pair<TPathId, NKikimrSchemeOp::TBackupTask*>> backupSnapshots;
    ui64 snapshotRedoBytes = 0;
    // One redo update contains two integer keys and two serialized protobuf values.
    // The full task bounds the two values. Include room for the update and cell headers.
    constexpr ui64 snapshotRowOverhead = 128;
    for (const auto& [pathId, isBackup] : TableSchemeSnapshots) {
        const auto* tableInfo = ss->Tables.FindPtr(pathId);
        auto& settings = tableInfo ? (*tableInfo)->BackupSettings
            : ss->ColumnTables.GetVerified(pathId).GetPtr()->BackupSettings;
        if (isBackup) {
            snapshotRedoBytes += settings.ByteSizeLong() + snapshotRowOverhead;
            backupSnapshots.emplace_back(pathId, &settings);
        } else {
            ss->PersistTableSchemeSnapshot(db, pathId, settings);
        }
    }

    if (!backupSnapshots.empty()) {
        // Use the same limit as the final redo check in TTxOperationPropose.
        const ui64 limitBytes = (ui64(ss->MaxCommitRedoMB) - 1) << 20;
        const ui64 redoBytes = txc.DB.GetCommitRedoBytes();
        if (redoBytes >= limitBytes || snapshotRedoBytes >= limitBytes - redoBytes) {
            YDB_LOG_WARN_CTX(ctx, "Skipping table scheme snapshots for backup copies over the redo budget",
                {"snapshots", backupSnapshots.size()},
                {"snapshotRedoBytes", snapshotRedoBytes},
                {"redoBytes", redoBytes},
                {"limitBytes", limitBytes},
            );
            for (const auto& [pathId, settings] : backupSnapshots) {
                settings->Clear();
            }
        } else {
            for (const auto& [pathId, settings] : backupSnapshots) {
                ss->PersistTableSchemeSnapshot(db, pathId, *settings);
            }
        }
    }
}

}
