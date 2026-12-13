#include "columnshard_impl.h"
#include "columnshard_private_events.h"
#include "columnshard_schema.h"

#include "bg_tasks/adapter/adapter.h"
#include "bg_tasks/manager/manager.h"
#include "blobs_action/storages_manager/manager.h"
#include "data_accessor/manager.h"
#include "engines/column_engine_logs.h"
#include "hooks/abstract/abstract.h"
#include "loading/stages.h"
#include "tx_reader/abstract.h"
#include "tx_reader/composite.h"

#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tx/columnshard/blobs_action/blob_manager_db.h>
#include <ydb/core/tx/columnshard/operations/write.h>
#include <ydb/core/tx/columnshard/transactions/locks_db.h>
#include <ydb/core/tx/tiering/manager.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

using namespace NTabletFlatExecutor;

class TTxInit: public TTransactionBase<TColumnShard> {
public:
    using TBase::TBase;

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_INIT;
    }

private:
    std::shared_ptr<ITxReader> StartReader;
    void SetDefaults();
    std::shared_ptr<ITxReader> BuildReader();
};

void TTxInit::SetDefaults() {
    Self->CurrentSchemeShardId = 0;
    Self->LastSchemaSeqNo = {};
    Self->LastSchemaSeqNoByPath.clear();
    Self->ProcessingParams.reset();
    Self->SnapshotOrdering.SetLastPlannedSnapshot(NOlap::TSnapshot::Zero());
    Self->SnapshotOrdering.SetLastCompletedTx(NOlap::TSnapshot::Zero());
    Self->OwnerPath.clear();
}

std::shared_ptr<ITxReader> TTxInit::BuildReader() {
    auto result = std::make_shared<TTxCompositeReader>("composite_init");
    result->AddNamePrefix("startup/tx_init/");
    result->AddChildren(std::make_shared<NLoading::TSpecialValuesInitializer>("special_values", Self));
    result->AddChildren(std::make_shared<NLoading::TOperationsManagerInitializer>("operations_manager", Self));
    result->AddChildren(std::make_shared<NLoading::TTablesManagerInitializer>("tables_manager", Self));
    result->AddChildren(std::make_shared<NLoading::TEssentialStatsInitializer>("essential_stats", Self));
    result->AddChildren(std::make_shared<NLoading::TTxControllerInitializer>("tx_controller", Self));
    result->AddChildren(std::make_shared<NLoading::TStoragesManagerInitializer>("storages_manager", Self));
    result->AddChildren(std::make_shared<NLoading::TDBLocksInitializer>("db_locks", Self));
    result->AddChildren(std::make_shared<NLoading::TBackgroundSessionsInitializer>("bg_sessions", Self));
    result->AddChildren(std::make_shared<NLoading::TSharingSessionsInitializer>("sharing_sessions", Self));
    result->AddChildren(std::make_shared<NLoading::TInFlightReadsInitializer>("in_flight_reads", Self));
    result->AddChildren(std::make_shared<NLoading::TTiersManagerInitializer>("tiers_manager", Self));
    result->SetOrbit(Self->StartupTimeline.MutableOrbit());
    return result;
}

bool TTxInit::Execute(TTransactionContext& txc, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"event", "initialize_shard"});
    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "TTxInit.Execute at tablet",
        {"tabletId", Self->TabletID()});

    try {
        if (!StartReader) {
            SetDefaults();
            StartReader = BuildReader();
        }
        if (!StartReader->Execute(txc, ctx)) {
            return false;
        }
        StartReader = nullptr;
        if (!Self->DeferredPortionLoader.IsEnabled()) {
            NOlap::TDbWrapper db(txc.DB, nullptr);
            Self->DataStats->RecalculateEssentials(db);
            Self->PublishShardCounters();
        }
        Self->PublishTabletResourceUsage(ctx);
    } catch (const TNotReadyTabletException&) {
        YDB_LOG_ERROR_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
            {"event", "tablet not ready"});
        return false;
    } catch (const TSchemeErrorTabletException& ex) {
        Y_UNUSED(ex);
        Y_ABORT();
    } catch (...) {
        Y_ABORT("there must be no leaked exceptions");
    }

    return true;
}

void TTxInit::Complete(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"process", "TTxInit::Complete"});
    Self->StartupTimeline.OnTxInitFinished();
    YDB_LOG_VERIFY(!Self->IsTxInitFinished);
    Self->IsTxInitFinished = true;
    Self->TrySwitchToWork(ctx);
    if (Self->SpaceWatcher->SubDomainPathId) {
        Self->SpaceWatcher->StartWatchingSubDomainPathId();
    } else {
        Self->SpaceWatcher->StartFindSubDomainPathId();
    }
}

class TTxDiscardPendingNoTxBlobs: public TTransactionBase<TColumnShard> {
    static constexpr size_t BlobsPerTx = 1024;
    bool Finished = false;

public:
    using TBase::TBase;

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NOlap::TBlobManagerDb db(txc.DB);
        return db.DiscardPendingNoTxBlobs(NOlap::TTabletId(Self->TabletID()), BlobsPerTx, Finished);
    }

    void Complete(const TActorContext& ctx) override {
        if (Finished) {
            Self->StartupTimeline.OnPendingNoTxBlobCleanupFinished();
            Self->Execute(new TTxInit(Self), ctx);
        } else {
            Self->Execute(new TTxDiscardPendingNoTxBlobs(Self), ctx);
        }
    }

    TTxType GetTxType() const override {
        return TXTYPE_DISCARD_PENDING_NOTX_BLOBS;
    }
};

void TColumnShard::OnNormalizationFinished(const TActorContext& ctx) {
    StartupTimeline.OnNormalizationFinished();
    Execute(new TTxDiscardPendingNoTxBlobs(this), ctx);
}

class TTxUpdateSchema: public TTransactionBase<TColumnShard> {
    std::vector<NOlap::INormalizerTask::TPtr> NormalizerTasks;

public:
    TTxUpdateSchema(TColumnShard* self)
        : TBase(self)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_UPDATE_SCHEMA;
    }
};

bool TTxUpdateSchema::Execute(TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"process", "TTxUpdateSchema::Execute"});
    YDB_LOG_INFO_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"step", "TTxUpdateSchema.Execute_Start"},
        {"details", Self->NormalizerController.DebugString()});

    while (!Self->NormalizerController.IsNormalizationFinished()) {
        auto normalizer = Self->NormalizerController.GetNormalizer();
        auto result = normalizer->Init(Self->NormalizerController, txc);
        if (result.IsSuccess()) {
            NormalizerTasks = result.DetachResult();
            if (!NormalizerTasks.empty()) {
                YDB_LOG_WARN_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
                    {"normalizerController", Self->NormalizerController.DebugString()},
                    {"tasksCount", NormalizerTasks.size()});
                break;
            }
            NIceDb::TNiceDb db(txc.DB);
            Self->NormalizerController.OnNormalizerFinished(db);
            Self->NormalizerController.SwitchNormalizer();
        } else {
            Self->NormalizerController.GetCounters().OnNormalizerFails();
            YDB_LOG_INFO_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
                {"step", "TTxUpdateSchema.Execute_Failed"},
                {"details", Self->NormalizerController.DebugString()});
            return false;
        }
    }
    YDB_LOG_INFO_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"step", "TTxUpdateSchema.Execute_Finish"});
    return true;
}

void TTxUpdateSchema::Complete(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"process", "TTxUpdateSchema::Complete"});
    YDB_LOG_INFO("",
        {"step", "TTxUpdateSchema.Complete"});
    if (NormalizerTasks.empty()) {
        YDB_LOG_VERIFY(Self->NormalizerController.IsNormalizationFinished(),
            {"details", Self->NormalizerController.DebugString()});
        Self->OnNormalizationFinished(ctx);
        return;
    }

    NOlap::TNormalizationContext nCtx;
    nCtx.SetShardActor(Self->SelfId());
    nCtx.SetResourceSubscribeActor(Self->ResourceSubscribeActor);

    for (auto&& task : NormalizerTasks) {
        Self->NormalizerController.GetCounters().OnNormalizerStart();
        task->Start(Self->NormalizerController, nCtx);
    }
}

class TTxApplyNormalizer: public TTransactionBase<TColumnShard> {
public:
    TTxApplyNormalizer(TColumnShard* self, NOlap::INormalizerChanges::TPtr changes)
        : TBase(self)
        , IsDryRun(self->NormalizerController.GetNormalizer()->GetIsDryRun())
        , Changes(changes)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_APPLY_NORMALIZER;
    }

private:
    const bool IsDryRun;
    bool NormalizerFinished = false;
    NOlap::INormalizerChanges::TPtr Changes;
};

bool TTxApplyNormalizer::Execute(TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"event", "TTxApplyNormalizer::Execute"});
    YDB_LOG_INFO("",
        {"step", "TTxApplyNormalizer.Execute"},
        {"details", Self->NormalizerController.DebugString()},
        {"dryRun", IsDryRun});
    if (!IsDryRun) {
        if (!Changes->ApplyOnExecute(txc, Self->NormalizerController)) {
            return false;
        }
    }

    if (Self->NormalizerController.GetNormalizer()->DecActiveCounters() == 0) {
        NormalizerFinished = true;
        NIceDb::TNiceDb db(txc.DB);
        Self->NormalizerController.OnNormalizerFinished(db);
    }
    return true;
}

void TTxApplyNormalizer::Complete(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"event", "TTxApplyNormalizer::Complete"});
    YDB_LOG_VERIFY(!Self->NormalizerController.IsNormalizationFinished(),
        {"details", Self->NormalizerController.DebugString()});
    YDB_LOG_WARN("",
        {"event", "apply_normalizer_changes"},
        {"details", Self->NormalizerController.DebugString()},
        {"size", Changes->GetSize()},
        {"dryRun", IsDryRun});
    if (IsDryRun) {
        YDB_LOG_WARN("",
            {"event", "normalizer_changes_dry_run"},
            {"normalizer", Self->NormalizerController.GetNormalizer()->GetClassName()},
            {"changes", Changes->DebugString()});
    } else {
        Changes->ApplyOnComplete(Self->NormalizerController);
    }
    if (!NormalizerFinished) {
        return;
    }

    if (Self->NormalizerController.SwitchNormalizer()) {
        Self->Execute(new TTxUpdateSchema(Self), ctx);
    } else {
        YDB_LOG_VERIFY(Self->NormalizerController.IsNormalizationFinished(),
            {"details", Self->NormalizerController.DebugString()});
        Self->OnNormalizationFinished(ctx);
    }
}

/// Create local database on tablet start if none
class TTxInitSchema: public TTransactionBase<TColumnShard> {
public:
    TTxInitSchema(TColumnShard* self)
        : TBase(self)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;

    TTxType GetTxType() const override {
        return TXTYPE_INIT_SCHEMA;
    }
};

bool TTxInitSchema::Execute(TTransactionContext& txc, const TActorContext&) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"process", "TTxInitSchema::Execute"});
    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "TxInitSchema.Execute at tablet",
        {"tabletId", Self->TabletID()});

    const bool isFirstRun = txc.DB.GetScheme().IsEmpty();
    NIceDb::TNiceDb(txc.DB).Materialize<Schema>();

    if (!NYDBTest::TControllers::GetColumnShardController()->BuildLocalBaseModifier()) {
        NIceDb::TNiceDb db(txc.DB);
        if (!Self->NormalizerController.InitControllerState(db)) {
            return false;
        }
    }
    {
        NOlap::TNormalizationController::TInitContext initCtx(Self->Info(), Self->TabletID(), Self->SelfId());
        Self->NormalizerController.InitNormalizers(initCtx);
    }

    if (isFirstRun) {
        txc.DB.Alter().SetExecutorAllowLogBatching(gAllowLogBatchingDefaultValue);
        txc.DB.Alter().SetExecutorLogFlushPeriod(TDuration::MicroSeconds(500));
        txc.DB.Alter().SetExecutorCacheSize(500000);
    } else {
        auto localBaseModifier = NYDBTest::TControllers::GetColumnShardController()->BuildLocalBaseModifier();
        if (localBaseModifier) {
            localBaseModifier->Apply(txc);
        }
    }

    // Enable compression for the SmallBlobs table
    const auto* smallBlobsDefaultColumnFamily = txc.DB.GetScheme().DefaultFamilyFor(Schema::SmallBlobs::TableId);
    if (!smallBlobsDefaultColumnFamily || smallBlobsDefaultColumnFamily->Codec != NTable::TAlter::ECodec::LZ4) {
        txc.DB.Alter().SetFamilyCompression(Schema::SmallBlobs::TableId, 0, NTable::TAlter::ECodec::LZ4);
    }

    // SmallBlobs table has compaction policy suitable for a big table
    const auto* smallBlobsTable = txc.DB.GetScheme().GetTableInfo(Schema::SmallBlobs::TableId);
    NLocalDb::TCompactionPolicyPtr bigTableCompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    bigTableCompactionPolicy->MinDataPageSize = 32 * 1024;
    if (!smallBlobsTable || !smallBlobsTable->CompactionPolicy ||
        smallBlobsTable->CompactionPolicy->Generations.size() != bigTableCompactionPolicy->Generations.size()) {
        txc.DB.Alter().SetCompactionPolicy(Schema::SmallBlobs::TableId, *bigTableCompactionPolicy);
    }

    return true;
}

void TTxInitSchema::Complete(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", Self->TabletID()},
        {"process", "TTxInitSchema::Complete"});
    Self->StartupTimeline.OnTxInitSchemaFinished();
    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "TxInitSchema.Complete at tablet",
        {"tabletId", Self->TabletID()});
    Self->Execute(new TTxUpdateSchema(Self), ctx);
}

ITransaction* TColumnShard::CreateTxInitSchema() {
    return new TTxInitSchema(this);
}

void TColumnShard::Handle(TEvPrivate::TEvNormalizerResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxApplyNormalizer(this, ev->Get()->GetChanges()), ctx);
}

}   // namespace NKikimr::NColumnShard
