#include "stages.h"

#include <ydb/core/protos/tx_columnshard.pb.h>
#include <ydb/core/tx/columnshard/bg_tasks/manager/manager.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/tracing/startup_probes.h>
#include <ydb/core/tx/columnshard/transactions/locks_db.h>
#include <ydb/core/tx/tiering/manager.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard::NLoading {

bool TEssentialStatsInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NOlap::TDbWrapper db(txc.DB, nullptr);
    return Self->DataStats->LoadEssentials(db);
}

bool TEssentialStatsInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return Schema::Precharge<Schema::EssentialStats>(db, txc.DB.GetScheme());
}

bool TTxControllerInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    auto localTxController = std::make_unique<TTxController>(*Self);
    if (!localTxController->Load(txc)) {
        return false;
    }
    Self->ProgressTxController.swap(localTxController);
    return true;
}

bool TTxControllerInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return Schema::Precharge<Schema::TxInfo>(db, txc.DB.GetScheme());
}

bool TOperationsManagerInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    auto localOperationsManager = std::make_unique<TOperationsManager>();
    if (!localOperationsManager->Load(txc)) {
        return false;
    }
    Self->OperationsManager.swap(localOperationsManager);
    return true;
}

bool TOperationsManagerInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return (int)Schema::Precharge<Schema::Operations>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::OperationTxIds>(db, txc.DB.GetScheme());
}

bool TStoragesManagerInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    YDB_LOG_VERIFY(Self->StoragesManager);
    if (!Self->StoragesManager->LoadIdempotency(txc.DB)) {
        return false;
    }
    return true;
}

bool TStoragesManagerInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return (int)Schema::Precharge<Schema::BlobsToKeep>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::BlobsToDelete>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::BlobsToDeleteWT>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::SharedBlobIds>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::BorrowedBlobIds>(db, txc.DB.GetScheme());
}

bool TDBLocksInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    if (txc.DB.GetScheme().GetTableInfo(Schema::Locks::TableId)) {
        TColumnShardLocksDb locksDb(*Self, txc);
        if (!Self->SysLocks.Load(locksDb)) {
            return false;
        }
    }
    return true;
}

bool TDBLocksInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return Schema::Precharge<NColumnShard::Schema::Locks>(db, txc.DB.GetScheme());
}

bool TBackgroundSessionsInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    return Self->BackgroundSessionsManager->LoadIdempotency(txc);
}

bool TSharingSessionsInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    auto local = std::make_shared<NOlap::NDataSharing::TSessionsManager>();
    if (!local->Load(txc.DB, Self->TablesManager.GetPrimaryIndexAsOptional<NOlap::TColumnEngineForLogs>())) {
        return false;
    }
    Self->SharingSessionsManager = local;
    return true;
}

bool TInFlightReadsInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    TInFlightReadsTracker local(Self->StoragesManager, Self->Counters.GetRequestsTracingCounters());
    if (!local.LoadFromDatabase(txc.DB)) {
        return false;
    }
    Self->InFlightReadsTracker = std::move(local);
    return true;
}

bool TSpecialValuesInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) {
    NIceDb::TNiceDb db(txc.DB);
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::CurrentSchemeShardId, Self->CurrentSchemeShardId)) {
        return false;
    }
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastSchemaSeqNoGeneration, Self->LastSchemaSeqNo.Generation)) {
        return false;
    }
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastSchemaSeqNoRound, Self->LastSchemaSeqNo.Round)) {
        return false;
    }
    if (!Schema::GetSpecialProtoValue(db, Schema::EValueIds::ProcessingParams, Self->ProcessingParams)) {
        return false;
    }
    ui64 lastPlannedStep = 0;
    ui64 lastPlannedTxId = 0;
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastPlannedStep, lastPlannedStep) ||
        !Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastPlannedTxId, lastPlannedTxId)) {
        return false;
    }
    Self->SnapshotOrdering.SetLastPlannedSnapshot({ lastPlannedStep, lastPlannedTxId });
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastExportNumber, Self->LastExportNo)) {
        return false;
    }
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::OwnerPath, Self->OwnerPath)) {
        return false;
    }

    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::SubDomainLocalPathId, Self->SpaceWatcher->SubDomainPathId)) {
        return false;
    }

    const auto loadFlag = [&db](Schema::EValueIds key, bool& flag) {
        ui64 value = 0;
        if (!Schema::GetSpecialValueOpt(db, key, value)) {
            return false;
        }
        flag = value != 0;
        return true;
    };
    auto& watcher = *Self->SpaceWatcher;
    if (!loadFlag(Schema::EValueIds::SubDomainOutOfSpace, watcher.SubDomainDiskQuotaExceeded) ||
        !loadFlag(Schema::EValueIds::SubDomainStorageSpaceExhausted, watcher.SubDomainStorageSpaceExhausted) ||
        !loadFlag(Schema::EValueIds::SubDomainSmallBlobsQuotaExceeded, watcher.SubDomainSmallBlobsQuotaExceeded)) {
        return false;
    }

    {
        ui64 lastCompletedStep = 0;
        ui64 lastCompletedTx = 0;
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCompletedStep, lastCompletedStep)) {
            return false;
        }
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCompletedTxId, lastCompletedTx)) {
            return false;
        }
        Self->SnapshotOrdering.SetLastCompletedTx({ lastCompletedStep, lastCompletedTx });
    }
    {
        ui64 noTxStep = 0;
        ui64 noTxId = 0;
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCommittedNoTxStep, noTxStep) ||
            !Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCommittedNoTxId, noTxId)) {
            return false;
        }
        Self->SnapshotOrdering.AdvanceNoTxCommitSnapshot({ noTxStep, noTxId });
    }
    {
        ui64 internalStep = 0;
        ui64 internalTxId = 0;
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastInternalCommitStep, internalStep) ||
            !Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastInternalCommitTxId, internalTxId)) {
            return false;
        }
        Self->SnapshotOrdering.AdvanceInternalCommitSnapshot({ internalStep, internalTxId });
    }
    {
        ui64 lastCleanupStep = 0;
        ui64 lastCleanupTxId = 0;
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCleanupSnapshotStep, lastCleanupStep)) {
            return false;
        }
        if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastCleanupSnapshotTxId, lastCleanupTxId)) {
            return false;
        }
        Self->LastCleanupSnapshot = NOlap::TSnapshot(lastCleanupStep, lastCleanupTxId);
    }

    auto rowset = db.Table<Schema::TableInfoV1>().Range().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const auto schemeShardLocalPathId =
            TSchemeShardLocalPathId::FromRawValue(rowset.GetValue<Schema::TableInfoV1::SchemeShardLocalPathId>());
        const auto serializedBackupTx = rowset.HaveValue<Schema::TableInfoV1::LastCompletedBackupTransaction>()
                                            ? rowset.GetValue<Schema::TableInfoV1::LastCompletedBackupTransaction>()
                                            : TString{};
        if (serializedBackupTx) {
            NKikimrTxColumnShard::TCompletedBackupTransaction backupTx;
            if (backupTx.ParseFromString(serializedBackupTx)) {
                Self->LastCompletedBackupTransactions[schemeShardLocalPathId] = backupTx;
                Self->LastCompletedBackupTransactionsByTxId[backupTx.GetTxId()] = backupTx;
            } else {
                YDB_LOG_ERROR("",
                    {"event", "cannot_parse_last_completed_backup_transaction"},
                    {"schemeShardLocalPathId", schemeShardLocalPathId},
                    {"serializedSize", serializedBackupTx.size()});
            }
        }
        if (!rowset.Next()) {
            return false;
        }
    }

    // a finished stage does not run again
    if (Self->ProcessingParams) {
        Self->StartupTimeline.OnMediatorTimeRegistrationStarted();
        Self->MediatorTime.RegisterAndStartCatchUp(*Self->ProcessingParams, ctx);
    }
    return true;
}

bool TSpecialValuesInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return Schema::Precharge<Schema::Value>(db, txc.DB.GetScheme()) && Schema::Precharge<Schema::TableInfoV1>(db, txc.DB.GetScheme());
}

bool TTablesManagerInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    TTablesManager tablesManagerLocal(
        Self->StoragesManager, Self->DataAccessorsManager.GetObjectPtrVerified(), Self->DataStats, Self->TabletID());
    {
        TMemoryProfileGuard g("TTxInit/TTablesManager");
        if (!tablesManagerLocal.InitFromDB(db, Self->Info(), &LoadDurations)) {
            return false;
        }
    }
    const std::pair<TString, TDuration> steps[] = {
        { "tables", LoadDurations.Tables },
        { "schema_presets", LoadDurations.SchemaPresets },
        { "table_versions", LoadDurations.TableVersions },
        { "schema_preset_versions", LoadDurations.SchemaPresetVersions },
    };
    for (const auto& [step, duration] : steps) {
        TraceStartupStageFinished(Self->StartupTimeline.MutableOrbit(), Self->TabletID(), GetStageName() + "/" + step, duration);
    }
    Self->Counters.GetTabletCounters()->SetCounter(COUNTER_TABLES, tablesManagerLocal.GetTables().size());
    Self->Counters.GetTabletCounters()->SetCounter(COUNTER_TABLE_PRESETS, tablesManagerLocal.GetSchemaPresets().size());
    Self->Counters.GetTabletCounters()->SetCounter(COUNTER_TABLE_TTLS, tablesManagerLocal.GetTtl().size());

    Self->TablesManager = std::move(tablesManagerLocal);
    Self->ApplyColumnShardConfig();
    return true;
}

std::shared_ptr<NKikimr::ITxReader> TTablesManagerInitializer::BuildNextReaderAfterLoad() {
    if (Self->TablesManager.HasPrimaryIndex()) {
        const bool deferPortions = Self->DeferredPortionLoader.EnableIfSupported();
        return Self->TablesManager.MutablePrimaryIndex().BuildLoader(
            std::make_shared<TBlobGroupSelector>(Self->Info()), Self->GetOperationsManager().GetUncommittedPortionAddresses(), !deferPortions);
    } else {
        return nullptr;
    }
}

bool TTablesManagerInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return (int)Schema::Precharge<Schema::SchemaPresetInfo>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::SchemaPresetVersionInfo>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::TableInfo>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::TableTruncateMarkers>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::TableVersionInfo>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::TtlSettingsPresetInfo>(db, txc.DB.GetScheme()) &
           (int)Schema::Precharge<Schema::TtlSettingsPresetVersionInfo>(db, txc.DB.GetScheme());
}

bool TTiersManagerInitializer::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    auto rowset = db.Table<Schema::TableVersionInfo>().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    THashSet<NTiers::TExternalStorageId> usedTiers;
    while (!rowset.EndOfSet()) {
        NKikimrTxColumnShard::TTableVersionInfo versionInfo;
        YDB_LOG_VERIFY(versionInfo.ParseFromString(rowset.GetValue<Schema::TableVersionInfo::InfoProto>()));
        if (versionInfo.GetTtlSettings().HasEnabled()) {
            NOlap::TTiering tiering;
            tiering.DeserializeFromProto(versionInfo.GetTtlSettings().GetEnabled()).Validate();
            const auto versionTiers = tiering.GetUsedTiers();
            usedTiers.insert(versionTiers.begin(), versionTiers.end());
        }

        if (!rowset.Next()) {
            return false;
        }
    }
    Self->Tiers->ActivateTiers(usedTiers, false);

    // Construct all tier operators before the storage initialization stage loads their queues.
    for (const auto& tierId : usedTiers) {
        Self->StoragesManager->GetOperator(tierId.ToString());
    }
    return true;
}

bool TTiersManagerInitializer::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return static_cast<int>(Schema::Precharge<Schema::TableVersionInfo>(db, txc.DB.GetScheme())) &
           static_cast<int>(Schema::Precharge<Schema::TierBlobsToDelete>(db, txc.DB.GetScheme())) &
           static_cast<int>(Schema::Precharge<Schema::TierBlobsToDeleteWT>(db, txc.DB.GetScheme())) &
           static_cast<int>(Schema::Precharge<Schema::TierBlobsDraft>(db, txc.DB.GetScheme()));
}

}   // namespace NKikimr::NColumnShard::NLoading
