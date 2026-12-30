#include "blob.h"
#include "columnshard_impl.h"
#include "columnshard_schema.h"
#include "scan_snapshot_guard.h"

#include "blobs_action/bs/storage.h"
#include "blobs_reader/task.h"
#include "common/tablet_id.h"
#include "maintenance/move_data/coordinator.h"
#include "resource_subscriber/task.h"

#ifndef KIKIMR_DISABLE_S3_OPS
#include "blobs_action/tier/storage.h"
#endif

#include "bg_tasks/adapter/adapter.h"
#include "bg_tasks/events/events.h"
#include "bg_tasks/manager/manager.h"
#include "blobs_action/storages_manager/manager.h"
#include "blobs_action/transaction/tx_gc_indexed.h"
#include "blobs_action/transaction/tx_remove_blobs.h"
#include "blobs_reader/actor.h"
#include "column_fetching/cache_policy.h"
#include "data_accessor/manager.h"
#include "data_reader/contexts.h"
#include "data_reader/fetcher.h"
#include "data_sharing/destination/session/destination.h"
#include "data_sharing/source/session/source.h"
#include "engines/changes/cleanup_portions.h"
#include "engines/changes/cleanup_tables.h"
#include "engines/changes/general_compaction.h"
#include "engines/changes/ttl.h"
#include "hooks/abstract/abstract.h"
#include "resource_subscriber/counters.h"
#include "transactions/operators/ev_write/sync.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tx/columnshard/data_reader/compaction_cpu.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/data_source_probes.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/probes.h>
#include <ydb/core/tx/columnshard/engines/scheme/schema_version.h>
#include <ydb/core/tx/columnshard/local_db_backup/events.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
#include <ydb/core/tx/columnshard/tracing/startup_probes.h>
#include <ydb/core/tx/conveyor/usage/service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>
#include <ydb/core/tx/priorities/usage/abstract.h>
#include <ydb/core/tx/priorities/usage/events.h>
#include <ydb/core/tx/priorities/usage/service.h>
#include <ydb/core/tx/tiering/manager.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/workload_manager/gateway.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>
#include <util/generic/object_counter.h>
#include <util/generic/size_literals.h>

#include <mutex>

#define YDB_LOG_THIS_FILE_COMPONENT TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

// NOTE: We really want to batch log records by default in columnshards!
// But in unittests we want to test both scenarios
bool gAllowLogBatchingDefaultValue = true;

namespace {

NTabletPipe::TClientConfig GetPipeClientConfig() {
    NTabletPipe::TClientConfig config;
    config.RetryPolicy = {
        .MinRetryTime = TDuration::MilliSeconds(50),
        .MaxRetryTime = TDuration::Seconds(2),
    };
    return config;
}

void RegisterProbes() {
    static std::once_flag registered;
    std::call_once(registered, [] {
        using namespace NOlap::NReader;
        NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(YDB_CS_SCAN));
        NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(YDB_CS_DATA_SOURCE));
        NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(YDB_CS));
        NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(YDB_CS_STARTUP));
    });
}

}   // namespace

TColumnShard::TColumnShard(TTabletStorageInfo* info, const TActorId& tablet)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
    , TabletCountersHolder(new TProtobufTabletCounters<ESimpleCounters_descriptor, ECumulativeCounters_descriptor,
          EPercentileCounters_descriptor, ETxTypes_descriptor>())
    , Counters(*TabletCountersHolder)
    , StartupTimeline(TabletID(), Counters.GetCSCounters().Initialization)
    , MediatorTime(info->TabletID)
    , ProgressTxController(std::make_unique<TTxController>(*this))
    , StoragesManager(std::make_shared<NOlap::TStoragesManager>(*this))
    , DataLocksManager(std::make_shared<NOlap::NDataLocks::TManager>())
    , DataStats(std::make_shared<TShardDataStats>(StoragesManager, info->TabletID))
    , PeriodicWakeupActivationPeriod(NYDBTest::TControllers::GetColumnShardController()->GetPeriodicWakeupActivationPeriod())
    , StatsReportInterval(NYDBTest::TControllers::GetColumnShardController()->GetStatsReportInterval())
    , InFlightReadsTracker(StoragesManager, Counters.GetRequestsTracingCounters())
    , TablesManager(StoragesManager, nullptr, DataStats, info->TabletID)
    , ColumnShardConfig(std::make_unique<NKikimrConfig::TColumnShardConfig>())
    , Subscribers(std::make_shared<NSubscriber::TManager>(*this))
    , PipeClientCache(NTabletPipe::CreateBoundedClientCache(new NTabletPipe::TBoundedClientCacheConfig(), GetPipeClientConfig()))
    , CompactTaskSubscription(NOlap::TCompactColumnEngineChanges::StaticTypeName(), Counters.GetSubscribeCounters())
    , TTLTaskSubscription(NOlap::TTTLColumnEngineChanges::StaticTypeName(), Counters.GetSubscribeCounters())
    , ScanGate(Counters.GetTabletCounters(), TablesManager)
    , DeferredPortionLoader(TablesManager, *DataLocksManager)
    , BackgroundController(Counters.GetBackgroundControllerCounters())
    , NormalizerController(StoragesManager, Counters.GetSubscribeCounters())
    , SysLocks(this)
    , SpaceWatcher(std::unique_ptr<TSpaceWatcher>(new TSpaceWatcher(this), std::default_delete<TSpaceWatcher>()))
    , MoveDataCoordinator(std::make_unique<TMoveDataCoordinator>(this))
{
    YDB_LOG_VERIFY(TabletActivityImpl->Inc() == 1);
    RegisterProbes();
}

TColumnShard::~TColumnShard() = default;

void TColumnShard::OnDetach(const TActorContext& ctx) {
    Die(ctx);
}

void TColumnShard::OnTabletDead(TEvTablet::TEvTabletDead::TPtr& ev, const TActorContext& ctx) {
    Y_UNUSED(ev);
    Die(ctx);
}

void TColumnShard::RescheduleWaitingReads() {
    if (const std::optional<ui64> step = ScanGate.ReleaseReadableSnapshot(SnapshotOrdering.GetMaxAllowedScanSnapshot(*ProgressTxController))) {
        WaitForScanPlanStep(*step);
    }
}

void TColumnShard::PublishMinSnapshotForNewScans(const IScanSnapshotGuard& guard) const {
    const ui64 minNewScanStep = guard.GetMinSnapshotForNewReads().GetPlanStep();
    // If SnapshotRegistry is not ready yet, we wanna publish 0 instead of (now - 0) - too big value, breaks charts
    ui64 maxNewScanAgeSeconds = 0;
    if (minNewScanStep != 0) {
        ui64 nowStep = SnapshotOrdering.GetMaxObservedStep();
        maxNewScanAgeSeconds = nowStep > minNewScanStep ? (nowStep - minNewScanStep) / 1000 : 0;
    }
    Counters.GetRequestsTracingCounters()->OnMaxNewScanAgeSeconds(maxNewScanAgeSeconds);
}

NOlap::TSnapshot TColumnShard::GetMinSnapshotForNewReads() const {
    auto guard = CreateScanSnapshotGuard(
        SnapshotOrdering.GetMaxObservedStep(), CurrentSchemeShardId, LastCleanupSnapshot, InFlightReadsTracker, TablesManager);
    PublishMinSnapshotForNewScans(*guard);
    return guard->GetMinSnapshotForNewReads();
}

bool TColumnShard::MayStartScanAt(const NOlap::TSnapshot& snapshot, const NColumnShard::TSchemeShardLocalPathId& schemeShardLocalPathId) const {
    auto guard = CreateScanSnapshotGuard(
        SnapshotOrdering.GetMaxObservedStep(), CurrentSchemeShardId, LastCleanupSnapshot, InFlightReadsTracker, TablesManager);
    PublishMinSnapshotForNewScans(*guard);
    return guard->MayStartScanAt(snapshot, schemeShardLocalPathId);
}

std::unique_ptr<NOlap::ISnapshotHolders> TColumnShard::GetSnapshotHolders() const {
    auto guard = CreateScanSnapshotGuard(
        SnapshotOrdering.GetMaxObservedStep(), CurrentSchemeShardId, LastCleanupSnapshot, InFlightReadsTracker, TablesManager);
    PublishMinSnapshotForNewScans(*guard);
    return guard->BuildSnapshotHolders();
}

void TColumnShard::UpdateSchemaSeqNo(const TMessageSeqNo& seqNo, NTabletFlatExecutor::TTransactionContext& txc) {
    if (LastSchemaSeqNo < seqNo) {
        LastSchemaSeqNo = seqNo;

        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveSpecialValue(db, Schema::EValueIds::LastSchemaSeqNoGeneration, LastSchemaSeqNo.Generation);
        Schema::SaveSpecialValue(db, Schema::EValueIds::LastSchemaSeqNoRound, LastSchemaSeqNo.Round);
    }
}

void TColumnShard::ProtectSchemaSeqNo(const NKikimrTxColumnShard::TSchemaSeqNo& seqNoProto, NTabletFlatExecutor::TTransactionContext& txc) {
    auto seqNo = SeqNoFromProto(seqNoProto);
    if (LastSchemaSeqNo <= seqNo) {
        UpdateSchemaSeqNo(++seqNo, txc);
    }
}

void TColumnShard::RunSchemaTx(
    const NKikimrTxColumnShard::TSchemaTxBody& body, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    switch (body.TxBody_case()) {
        case NKikimrTxColumnShard::TSchemaTxBody::kInitShard: {
            RunInit(body.GetInitShard(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kEnsureTables: {
            for (const auto& tableProto : body.GetEnsureTables().GetTables()) {
                RunEnsureTable(tableProto, version, txc);
            }
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kAlterTable: {
            RunAlterTable(body.GetAlterTable(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kDropTable: {
            RunDropTable(body.GetDropTable(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kAlterStore: {
            RunAlterStore(body.GetAlterStore(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kMoveTable: {
            RunMoveTable(body.GetMoveTable(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kCopyTable: {
            RunCopyTable(body.GetCopyTable(), version, txc);
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::kTruncateTable: {
            const auto schemeShardLocalPathId = TSchemeShardLocalPathId::FromProto(body.GetTruncateTable());
            TablesManager.TruncateTableOnExecute(txc.DB, version, schemeShardLocalPathId);
            OperationsManager->BreakReadLocksForTable(schemeShardLocalPathId);
            PublishShardCounters();
            return;
        }
        case NKikimrTxColumnShard::TSchemaTxBody::TXBODY_NOT_SET: {
            break;
        }
    }
    Y_ABORT("Unsupported schema tx type");
}

void TColumnShard::RunInit(
    const NKikimrTxColumnShard::TInitShard& proto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    YDB_LOG_VERIFY(proto.HasOwnerPathId());
    const auto& tabletSchemeShardLocalPathId = NColumnShard::TSchemeShardLocalPathId::FromProto(proto);
    TablesManager.Init(db, tabletSchemeShardLocalPathId, Info());
    if (proto.HasOwnerPath()) {
        OwnerPath = proto.GetOwnerPath();
        Schema::SaveSpecialValue(db, Schema::EValueIds::OwnerPath, OwnerPath);
    }

    for (auto& createTable : proto.GetTables()) {
        RunEnsureTable(createTable, version, txc);
    }
}

void TColumnShard::RunEnsureTable(
    const NKikimrTxColumnShard::TCreateTable& tableProto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    const auto& schemeShardLocalPathId = TSchemeShardLocalPathId::FromProto(tableProto);

    if (const auto& internalPathId = TablesManager.ResolveInternalPathId(schemeShardLocalPathId, false);
        internalPathId && TablesManager.HasTable(*internalPathId, true)) {
        YDB_LOG_DEBUG("EnsureTable for existed path at tablet",
            {"pathId", TUnifiedOptionalPathId(internalPathId, schemeShardLocalPathId)},
            {"tabletID", TabletID()});
        return;
    }
    const auto internalPathId = TablesManager.GetOrCreateInternalPathId(schemeShardLocalPathId);

    YDB_LOG_INFO("EnsureTable for path with ttl at tablet",
        {"pathId", TUnifiedPathId::BuildValid(internalPathId, schemeShardLocalPathId)},
        {"ttlSettings", tableProto.GetTtlSettings()},
        {"tabletID", TabletID()});

    NKikimrTxColumnShard::TTableVersionInfo tableVerProto;
    internalPathId.ToProto(tableVerProto);

    // check schema changed

    std::optional<NKikimrSchemeOp::TColumnTableSchema> schema;
    if (tableProto.HasSchemaPreset()) {
        Y_ABORT_UNLESS(!tableProto.HasSchema(), "Tables has either schema or preset");

        TSchemaPreset preset;
        preset.Deserialize(tableProto.GetSchemaPreset());
        Y_ABORT_UNLESS(!preset.IsStandaloneTable());
        tableVerProto.SetSchemaPresetId(preset.GetId());

        if (TablesManager.RegisterSchemaPreset(preset, db)) {
            TablesManager.AddSchemaVersion(tableProto.GetSchemaPreset().GetId(), version, tableProto.GetSchemaPreset().GetSchema(), db);
        }
    } else {
        Y_ABORT_UNLESS(tableProto.HasSchema(), "Tables has either schema or preset");
        schema = tableProto.GetSchema();
    }

    {
        THashSet<NTiers::TExternalStorageId> usedTiers;
        TTableInfo table({ TUnifiedPathId::BuildValid(internalPathId, schemeShardLocalPathId) });
        if (tableProto.HasTtlSettings()) {
            const auto& ttlSettings = tableProto.GetTtlSettings();
            *tableVerProto.MutableTtlSettings() = ttlSettings;
            if (ttlSettings.HasEnabled()) {
                usedTiers = NOlap::TTiering::GetUsedTiers(ttlSettings.GetEnabled());
            }
        }
        TablesManager.RegisterTable(std::move(table), db);
        if (!usedTiers.empty()) {
            ActivateTiering(internalPathId, usedTiers);
        }
    }

    tableVerProto.SetSchemaPresetVersionAdj(tableProto.GetSchemaPresetVersionAdj());

    TablesManager.AddTableVersion(internalPathId, version, tableVerProto, schema, db);

    Counters.GetTabletCounters()->SetCounter(COUNTER_TABLES, TablesManager.GetTables().size());
    Counters.GetTabletCounters()->SetCounter(COUNTER_TABLE_PRESETS, TablesManager.GetSchemaPresets().size());
    Counters.GetTabletCounters()->SetCounter(COUNTER_TABLE_TTLS, TablesManager.GetTtl().size());
    ApplyColumnShardConfig();
}

void TColumnShard::RunAlterTable(
    const NKikimrTxColumnShard::TAlterTable& alterProto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    const auto& schemeShardLocalPathId = TSchemeShardLocalPathId::FromProto(alterProto);
    const auto& internalPathId = TablesManager.ResolveInternalPathIdVerified(schemeShardLocalPathId, false);
    Y_ABORT_UNLESS(TablesManager.HasTable(internalPathId), "AlterTable on a dropped or non-existent table");
    const auto& pathId = TUnifiedPathId::BuildValid(internalPathId, schemeShardLocalPathId);
    YDB_LOG_DEBUG("AlterTable at tablet",
        {"pathId", pathId},
        {"schema", alterProto.GetSchema()},
        {"ttlSettings", alterProto.GetTtlSettings()},
        {"tabletID", TabletID()});

    NKikimrTxColumnShard::TTableVersionInfo tableVerProto;
    std::optional<NKikimrSchemeOp::TColumnTableSchema> schema;
    if (alterProto.HasSchemaPreset()) {
        tableVerProto.SetSchemaPresetId(alterProto.GetSchemaPreset().GetId());
        TablesManager.AddSchemaVersion(alterProto.GetSchemaPreset().GetId(), version, alterProto.GetSchemaPreset().GetSchema(), db);
    } else if (alterProto.HasSchema()) {
        schema = alterProto.GetSchema();
    }

    if (alterProto.HasTtlSettings()) {
        const auto& ttlSettings = alterProto.GetTtlSettings();
        *tableVerProto.MutableTtlSettings() = ttlSettings;

        THashSet<NTiers::TExternalStorageId> usedTiers;
        if (ttlSettings.HasEnabled()) {
            usedTiers = NOlap::TTiering::GetUsedTiers(ttlSettings.GetEnabled());
        }
        ActivateTiering(internalPathId, usedTiers);
    }

    tableVerProto.SetSchemaPresetVersionAdj(alterProto.GetSchemaPresetVersionAdj());
    TablesManager.AddTableVersion(internalPathId, version, tableVerProto, schema, db);
    ApplyColumnShardConfig();
}

void TColumnShard::RunDropTable(
    const NKikimrTxColumnShard::TDropTable& dropProto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    const auto& schemeShardLocalPathId = TSchemeShardLocalPathId::FromProto(dropProto);
    const auto& internalPathId = TablesManager.ResolveInternalPathId(schemeShardLocalPathId, false);

    if (!internalPathId) {
        YDB_LOG_DEBUG("DropTable for unknown or deleted scheme shard at tablet",
            {"pathId", schemeShardLocalPathId},
            {"tabletID", TabletID()});
        return;
    }

    const auto& pathId = TUnifiedPathId::BuildValid(*internalPathId, schemeShardLocalPathId);
    if (!TablesManager.HasTable(*internalPathId)) {
        YDB_LOG_DEBUG("DropTable for unknown or deleted at tablet",
            {"pathId", pathId},
            {"tabletID", TabletID()});
        return;
    }

    YDB_LOG_DEBUG("DropTable for path at tablet",
        {"pathId", pathId},
        {"tabletID", TabletID()});
    TablesManager.DropTable(schemeShardLocalPathId, *internalPathId, version, db);
}

void TColumnShard::RunMoveTable(
    const NKikimrTxColumnShard::TMoveTable& proto, const NOlap::TSnapshot& /*version*/, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    const auto srcPathId = TSchemeShardLocalPathId::FromRawValue(proto.GetSrcPathId());
    const auto dstPathId = TSchemeShardLocalPathId::FromRawValue(proto.GetDstPathId());
    if (proto.HasDstPath()) {   //This check can be deleted in 25.3 or later
        OwnerPath = proto.GetDstPath();
        Schema::SaveSpecialValue(db, Schema::EValueIds::OwnerPath, OwnerPath);
    }
    TablesManager.MoveTableProgress(db, srcPathId, dstPathId);
}

void TColumnShard::RunCopyTable(
    const NKikimrTxColumnShard::TCopyTable& proto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);
    const auto srcPathId = TSchemeShardLocalPathId::FromRawValue(proto.GetSrcPathId());
    const auto dstPathId = TSchemeShardLocalPathId::FromRawValue(proto.GetDstPathId());
    TablesManager.CopyTableProgress(db, version, srcPathId, dstPathId);
}

void TColumnShard::RunAlterStore(
    const NKikimrTxColumnShard::TAlterStore& proto, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) {
    NIceDb::TNiceDb db(txc.DB);

    YDB_LOG_VERIFY(proto.HasStorePathId());
    const auto& storeSchemeShardLocalPathId = NColumnShard::TSchemeShardLocalPathId::FromProto(proto);
    const auto& tabletSchemeShardLocalPathId = TablesManager.GetTabletPathIdVerified().SchemeShardLocalPathId;
    YDB_LOG_VERIFY(tabletSchemeShardLocalPathId == storeSchemeShardLocalPathId,
        {"tabletPathId", tabletSchemeShardLocalPathId},
        {"storePathId", storeSchemeShardLocalPathId});

    for (ui32 id : proto.GetDroppedSchemaPresets()) {
        if (!TablesManager.HasPreset(id)) {
            continue;
        }
        TablesManager.DropPreset(id, version, db);
    }

    for (const auto& presetProto : proto.GetSchemaPresets()) {
        if (!TablesManager.HasPreset(presetProto.GetId())) {
            continue;   // we don't update presets that we don't use
        }
        TablesManager.AddSchemaVersion(presetProto.GetId(), version, presetProto.GetSchema(), db);
    }
    ApplyColumnShardConfig();
}

void TColumnShard::EnqueueBackgroundActivities() {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", TabletID()});
    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "EnqueueBackgroundActivities"});
    StoragesManager->GetOperatorVerified(NOlap::IStoragesManager::DefaultStorageId);
    StoragesManager->GetSharedBlobsManager()->GetStorageManagerVerified(NOlap::IStoragesManager::DefaultStorageId);
    Counters.GetCSCounters().OnStartBackground();

    if (!TablesManager.HasPrimaryIndex()) {
        YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"problem", "Background activities cannot be started: no index at tablet"});
        return;
    }
    //  !!!!!! MUST BE FIRST THROUGH DATA HAVE TO BE SAME IN SESSIONS AFTER TABLET RESTART
    SharingSessionsManager->Start(*this);

    // only for tests: the loading chains batch after batch by itself, this resumes it after the test brake
    ContinueDeferredPortionLoading(ActorContext());
    if (!MediatorTime.Ready()) {
        return;
    }
    SetupCompaction({});
    SetupCleanupSchemas();
    auto snapshotHolders = GetSnapshotHolders();
    SetupCleanupPortions(*snapshotHolders);
    SetupCleanupTables(*snapshotHolders);
    SetupMetadata();
    SetupTtl();
    SetupGC();

    RecheckForcedCompactions(NActors::TActivationContext::AsActorContext());
}

namespace {
class TCompactionAllocated: public NPrioritiesQueue::IRequest {
private:
    const NActors::TActorId TabletActorId;
    const std::shared_ptr<NOlap::TCompactionCpu> Cpu;

    // A compaction which waits for the CPU of its pool holds no slot of the queue, so it does not delay the others.
    bool TryAcquireResources() override {
        if (Cpu) {
            if (const auto delay = Cpu->TryAcquire()) {
                // Retry on the tablet so a schema or flag change is observed before requesting a slot again.
                NActors::TActivationContext::Schedule(
                    *delay, new NActors::IEventHandle(TabletActorId, {}, new TEvPrivate::TEvStartCompaction({}, Cpu)));
                return false;
            }
        }
        return true;
    }

    virtual void DoOnAllocated(const std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& guard) override {
        NActors::TActorContext::AsActorContext().Send(TabletActorId, new TEvPrivate::TEvStartCompaction(guard, Cpu));
    }

public:
    TCompactionAllocated(const NActors::TActorId& tabletActorId, const std::shared_ptr<NOlap::TCompactionCpu>& cpu = {})
        : TabletActorId(tabletActorId)
        , Cpu(cpu)
    {
    }
};

}   // namespace

void TColumnShard::SetupCompaction(const std::set<TInternalPathId>& pathIds) {
    TryScheduleCompaction(pathIds);
}

TString TColumnShard::GetCompactionPool() {
    const auto& app = AppDataVerified();
    if (!app.FeatureFlags.GetEnableCompositeConveyorScheduling() || !app.KqpComputeScheduler || !app.KqpComputeScheduler->IsEnabled()) {
        return {};
    }
    if (!app.WorkloadManagerGateway || !app.WorkloadManagerGateway->IsResourcePoolsEnabled(DatabaseId)) {
        return {};
    }
    const auto& index = TablesManager.GetPrimaryIndexSafe().GetVersionedIndex();
    TString pool = index.IsEmpty() ? TString{} : index.GetLastSchema()->GetIndexInfo().GetCompactionResourcePool();
    const bool tableOption = !pool.empty();
    if (!tableOption) {
        pool = app.ColumnShardConfig.GetDefaultCompactionResourcePool();
    }
    if (!pool) {
        return {};
    }
    // Nothing else registers the pool in the scheduler of the node until a query uses it there.
    if (DatabaseId && TrackedCompactionPool != pool) {
        app.WorkloadManagerGateway->TrackPool(DatabaseId, pool);
        TrackedCompactionPool = pool;
    }
    // Like a query without an explicit pool, a table without the option does not wait for an absent pool.
    // Neither does a table with the built-in pool, which is accepted without its scheme object.
    const bool waitForPool = tableOption && pool != NResourcePool::DEFAULT_POOL_ID;
    return waitForPool || NOlap::TCompactionCpu::IsPoolRegistered(DatabaseId, pool) ? pool : TString{};
}

void TColumnShard::TryScheduleCompaction(const std::set<TInternalPathId>& pathIds) {
    if (!MediatorTime.Ready()) {
        return;
    }
    if (!AppDataVerified().ColumnShardConfig.GetCompactionEnabled() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::Compaction)) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_compaction"},
            {"reason", "disabled"});
        return;
    }

    BackgroundController.CheckDeadlines();
    const TString pool = GetCompactionPool();
    if (PendingCompactionCpu && (PendingCompactionCpu->Pool.PoolId != pool || PendingCompactionCpu->Pool.DatabaseId != DatabaseId)) {
        // The answer to the queued request is ignored, see StartCompaction.
        PendingCompactionCpu.reset();
        CompactionCpuRequestQueued = false;
        BackgroundController.ResetWaitingPriority();
    }
    if (pool && !DatabaseId) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Waiting for database id for pooled compaction",
            {"pool", pool});
        return;
    }
    // Every pooled compaction takes its own slot of the queue together with its CPU slot.
    if (BackgroundController.HasCompactionSession() && (pool || !BackgroundController.GetCompactionsCount())) {
        BackgroundController.ClearCompactionSession();
    }
    if (pool) {
        if (!BackgroundController.CanStartMoreCompactions()) {
            return;
        }
    } else if (BackgroundController.GetCompactionsCount()) {
        if (TablesManager.GetPrimaryIndexSafe().UsesPullCompactionScheduling()) {
            if (BackgroundController.CanStartMoreCompactions() && BackgroundController.HasCompactionSession()) {
                StartCompactionTasksUpToLimit();
            }
        }
        return;
    }
    if (BackgroundController.HasCompactionSession()) {
        StartCompactionTasksUpToLimit();
        return;
    }
    const auto waitingPriority = BackgroundController.GetWaitingPriorityOptional();
    const ui64 priority = TablesManager.GetPrimaryIndexSafe().GetCompactionPriority(pathIds, waitingPriority);
    if (CompactionCpuRequestQueued) {
        // The queued request keeps its place in the queue until the priority grows.
        if (!waitingPriority || priority <= *waitingPriority) {
            return;
        }
        // The answer to the queued request may be on its way already, a new slot makes that answer stale.
        PendingCompactionCpu.reset();
    }
    if (priority) {
        BackgroundController.UpdateWaitingPriority(priority);
        if (pool) {
            if (!PendingCompactionCpu) {
                PendingCompactionCpu = std::make_shared<NOlap::TCompactionCpu>(DatabaseId, pool);
            }
            CompactionCpuRequestQueued = true;
            NPrioritiesQueue::TCompServiceOperator::Ask(
                PrioritizationClientId, priority, std::make_shared<TCompactionAllocated>(SelfId(), PendingCompactionCpu));
        } else if (pathIds.size()) {
            NPrioritiesQueue::TCompServiceOperator::AskMax(PrioritizationClientId, priority, std::make_shared<TCompactionAllocated>(SelfId()));
        } else {
            NPrioritiesQueue::TCompServiceOperator::Ask(PrioritizationClientId, priority, std::make_shared<TCompactionAllocated>(SelfId()));
        }
    } else {
        PendingCompactionCpu.reset();
    }
}

class TCompactionExecutor: public NOlap::NDataFetcher::IFetchCallback {
private:
    const ui64 TabletId;
    const NActors::TActorId ParentActorId;
    std::shared_ptr<NOlap::TColumnEngineChanges> Changes;
    std::shared_ptr<const NOlap::TVersionedIndex> VersionedIndex;
    std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard> ResourcesGuard;
    const TIndexationCounters Counters;
    const bool NeedBlobs = true;
    const std::shared_ptr<TAtomicCounter> TabletActivity;

    virtual bool IsAborted() const override {
        return !TabletActivity->Val();
    }

    virtual TString GetClassName() const override {
        return Changes->TypeString();
    }

    virtual void OnStageStarting(const NOlap::NDataFetcher::EFetchingStage stage) override {
        switch (stage) {
            case NOlap::NDataFetcher::EFetchingStage::AskAccessors:
                Changes->SetStage(NOlap::NChanges::EStage::AskAccessors);
                break;
            case NOlap::NDataFetcher::EFetchingStage::AskDataResources:
                Changes->SetStage(NOlap::NChanges::EStage::AskDataResources);
                break;
            case NOlap::NDataFetcher::EFetchingStage::AskAccessorResources:
                Changes->SetStage(NOlap::NChanges::EStage::AskAccessorResources);
                break;
            case NOlap::NDataFetcher::EFetchingStage::ReadBlobs:
                Changes->SetStage(NOlap::NChanges::EStage::ReadBlobs);
                break;
            case NOlap::NDataFetcher::EFetchingStage::Finished:
                Changes->SetStage(NOlap::NChanges::EStage::ReadyForConstruct);
                break;
            default:
                break;
        }
    }

    virtual void DoOnFinished(NOlap::NDataFetcher::TCurrentContext&& context) override {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"tabletId", TabletId},
            {"parentId", ParentActorId});
        if (NeedBlobs) {
            YDB_LOG_VERIFY(context.GetResourceGuards().size() == 3);
        } else {
            YDB_LOG_ENSURE(context.GetResourceGuards().size() == 1);
        }
        if (NeedBlobs) {
            Changes->Blobs = context.ExtractBlobs();
        }
        Changes->SetFetchedDataAccessors(
            NOlap::TDataAccessorsResult(context.ExtractPortionAccessors()), NOlap::TDataAccessorsInitializationContext(VersionedIndex));

        auto ev = std::make_unique<TEvPrivate::TEvWriteIndex>(Changes, false);
        Changes->FetchingContext.emplace(std::move(context));
        {
            NOlap::TConstructionContext context(*VersionedIndex, Counters);
            if (NeedBlobs) {
                const auto status = Changes->ConstructBlobs(context);
                if (status.IsFail()) {
                    DoOnError(status.GetErrorMessage());
                    return;
                }
            }
            if (!Changes->GetWritePortionsCount()) {
                ev->SetPutStatus(NKikimrProto::OK);
            }
        }
        TActorContext::AsActorContext().Send(ParentActorId, std::move(ev));
    }

    virtual ui64 GetNecessaryDataMemory(const std::shared_ptr<NOlap::NReader::NCommon::TColumnsSetIds>& columnIds,
        const std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>& acc) const override {
        YDB_LOG_VERIFY(!columnIds);
        if (!NeedBlobs) {
            return 0;
        }
        THashMap<ui32, ui64> memoryByColumns;
        for (auto&& a : acc) {
            THashMap<ui32, ui64> memoryByPortionColumns;
            for (auto&& c : a->GetRecordsVerified()) {
                const ui64 current = memoryByPortionColumns[c.GetEntityId()];
                memoryByPortionColumns[c.GetEntityId()] = std::max<ui64>(current, c.GetMeta().GetRawBytes());
            }
            for (auto&& c : memoryByPortionColumns) {
                memoryByColumns[c.first] += c.second;
            }
        }
        ui64 max = 0;
        for (auto&& c : memoryByColumns) {
            max = std::max(max, c.second);
        }
        return max;
    }

    virtual void DoOnError(const TString& errorMessage) override {
        auto ev = std::make_unique<TEvPrivate::TEvWriteIndex>(Changes, false);
        ev->SetPutStatus(NKikimrProto::ERROR);
        ev->ErrorMessage = errorMessage;
        TActorContext::AsActorContext().Send(ParentActorId, std::move(ev));
    }

public:
    TCompactionExecutor(const ui64 tabletId, const NActors::TActorId parentActorId, const std::shared_ptr<NOlap::TColumnEngineChanges>& changes,
        const std::shared_ptr<const NOlap::TVersionedIndex>& versionedIndex, const TIndexationCounters& counters,
        const std::shared_ptr<TAtomicCounter>& tabletActivity, const bool needBlobs = true)
        : TabletId(tabletId)
        , ParentActorId(parentActorId)
        , Changes(changes)
        , VersionedIndex(versionedIndex)
        , Counters(counters)
        , NeedBlobs(needBlobs)
        , TabletActivity(tabletActivity)
    {
    }
};

void TColumnShard::StartOneCompactionTask(const std::shared_ptr<NOlap::NCompaction::TGeneralCompactColumnEngineChanges>& indexChanges,
    const std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& guard, std::shared_ptr<NOlap::TCompactionCpu> cpu) {
    YDB_LOG_VERIFY(indexChanges);
    YDB_LOG_VERIFY(guard);
    indexChanges->SetActivityFlag(GetTabletActivity());
    indexChanges->SetQueueGuard(guard);
    indexChanges->Start(*this);
    StartCompactionDataFetching(indexChanges, std::move(cpu));
}

void TColumnShard::StartCompactionDataFetching(
    const std::shared_ptr<NOlap::NCompaction::TGeneralCompactColumnEngineChanges>& indexChanges, std::shared_ptr<NOlap::TCompactionCpu> cpu) {
    const ui64 compactionStageMemoryLimit =
        HasAppData() ? AppDataVerified().ColumnShardConfig.GetCompactionStageMemoryLimit() : NOlap::TGlobalLimits::GeneralCompactionMemoryLimit;
    auto actualIndexInfo = TablesManager.GetPrimaryIndex()->GetVersionedIndexReadonlyCopy();
    static std::shared_ptr<NOlap::NGroupedMemoryManager::TStageFeatures> stageFeatures =
        NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildStageFeatures("COMPACTION", compactionStageMemoryLimit);
    auto processGuard = NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildProcessGuard({ stageFeatures });
    NOlap::NDataFetcher::TRequestInput rInput(indexChanges->GetPortionsToAccess(), actualIndexInfo,
        NOlap::NBlobOperations::EConsumer::GENERAL_COMPACTION, indexChanges->GetTaskIdentifier(), processGuard, TabletID());
    auto env = std::make_shared<NOlap::NDataFetcher::TEnvironment>(DataAccessorsManager.GetObjectPtrVerified(), StoragesManager);
    const bool needBlobs = indexChanges->NeedConstruction();
    std::shared_ptr<NOlap::NDataFetcher::IFetchCallback> executor = std::make_shared<TCompactionExecutor>(
        TabletID(), SelfId(), indexChanges, actualIndexInfo, Counters.GetIndexationCounters(), TabletActivityImpl, needBlobs);
    if (needBlobs) {
        NOlap::NDataFetcher::TPortionsDataFetcher::StartFullPortionsFetching(
            std::move(rInput), std::move(executor), env, NConveyorComposite::ESpecialTaskCategory::Compaction, std::move(cpu));
    } else {
        NOlap::NDataFetcher::TPortionsDataFetcher::StartAccessorPortionsFetching(
            std::move(rInput), std::move(executor), env, NConveyorComposite::ESpecialTaskCategory::Compaction, std::move(cpu));
    }
}

void TColumnShard::StartCompactionTasksUpToLimit() {
    const auto& guard = BackgroundController.GetCompactionSessionGuard();
    if (!guard) {
        return;
    }
    while (BackgroundController.CanStartMoreCompactions()) {
        auto indexChanges = TablesManager.MutablePrimaryIndex().GetNextCompactionTask(DataLocksManager);
        if (!indexChanges) {
            if (!BackgroundController.GetCompactionsCount()) {
                BackgroundController.ClearCompactionSession();
            }
            break;
        }
        if (BackgroundController.GetCompactionsCount() == 0) {
            BackgroundController.SetMaxInflightCompactions(indexChanges->GetGranuleMeta()->GetMaxCompactionInflight());
        }
        StartOneCompactionTask(indexChanges, guard);
    }
}

void TColumnShard::StartCompaction(
    const std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& guard, const std::shared_ptr<NOlap::TCompactionCpu>& cpu) {
    if (cpu && cpu != PendingCompactionCpu) {
        return;
    }
    const TString pool = GetCompactionPool();
    if (cpu) {
        CompactionCpuRequestQueued = false;
        BackgroundController.ResetWaitingPriority();
        // No guard means that the pool had no CPU for the compaction.
        if (!guard || pool != cpu->Pool.PoolId || DatabaseId != cpu->Pool.DatabaseId) {
            TryScheduleCompaction({});
            return;
        }
        PendingCompactionCpu.reset();
        if (auto task = TablesManager.MutablePrimaryIndex().GetNextCompactionTask(DataLocksManager)) {
            Counters.GetCSCounters().OnSetupCompaction();
            if (!BackgroundController.GetCompactionsCount()) {
                BackgroundController.SetMaxInflightCompactions(task->GetGranuleMeta()->GetMaxCompactionInflight());
            }
            StartOneCompactionTask(task, guard, cpu);
            TryScheduleCompaction({});
        }
        return;
    }
    if (pool) {
        // The request was made before the tablet got its pool.
        BackgroundController.ResetWaitingPriority();
        TryScheduleCompaction({});
        return;
    }
    if (TablesManager.GetPrimaryIndexSafe().UsesPullCompactionScheduling()) {
        if (!BackgroundController.CanStartMoreCompactions() && BackgroundController.GetCompactionsCount()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event, reason",
                {"event", "skip_start_compaction"},
                {"reason", "compaction_inflight_full"});
            return;
        }
        Counters.GetCSCounters().OnSetupCompaction();
        BackgroundController.ResetWaitingPriority();
        if (!BackgroundController.HasCompactionSession()) {
            BackgroundController.SetCompactionSessionGuard(guard);
        }
        StartCompactionTasksUpToLimit();
        if (!BackgroundController.GetCompactionsCount()) {
            BackgroundController.ClearCompactionSession();
        }
        return;
    }

    if (BackgroundController.GetCompactionsCount()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event, reason",
            {"event", "skip_start_compaction"},
            {"reason", "compaction_in_progress"});
        return;
    }
    Counters.GetCSCounters().OnSetupCompaction();
    BackgroundController.ResetWaitingPriority();

    auto indexChangesList = TablesManager.MutablePrimaryIndex().StartCompaction(DataLocksManager);

    if (indexChangesList.empty()) {
        YDB_LOG_DEBUG("Compaction not started: cannot prepare compaction at tablet",
            {"tabletID", TabletID()});
        return;
    }

    for (const auto& indexChanges : indexChangesList) {
        YDB_LOG_VERIFY(indexChanges);
        auto compaction = std::dynamic_pointer_cast<NOlap::NCompaction::TGeneralCompactColumnEngineChanges>(indexChanges);
        YDB_LOG_VERIFY(compaction);
        StartOneCompactionTask(compaction, guard);
    }
}

class TDataAccessorsSubscriberBase: public NOlap::IDataAccessorRequestsSubscriber {
private:
    std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard> ResourcesGuard;

    virtual const std::shared_ptr<const TAtomicCounter>& DoGetAbortionFlag() const override {
        return Default<std::shared_ptr<const TAtomicCounter>>();
    }

    virtual void DoOnRequestsFinished(NOlap::TDataAccessorsResult&& result) override final {
        YDB_LOG_VERIFY(ResourcesGuard);
        DoOnRequestsFinished(std::move(result), std::move(ResourcesGuard));
    }

protected:
    virtual void DoOnRequestsFinished(
        NOlap::TDataAccessorsResult&& result, std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard>&& guard) = 0;

public:
    void SetResourcesGuard(const std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard>& guard) {
        YDB_LOG_VERIFY(!ResourcesGuard);
        YDB_LOG_VERIFY(guard);
        ResourcesGuard = guard;
    }
};

class TCSMetadataSubscriber: public TDataAccessorsSubscriberBase, public TObjectCounter<TCSMetadataSubscriber> {
private:
    NActors::TActorId TabletActorId;
    const std::shared_ptr<NOlap::IMetadataAccessorResultProcessor> Processor;
    const ui64 Generation;

    virtual void DoOnRequestsFinished(
        NOlap::TDataAccessorsResult&& result, std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard>&& guard) override {
        NActors::TActivationContext::Send(
            TabletActorId, std::make_unique<TEvPrivate::TEvMetadataAccessorsInfo>(Processor, Generation,
                               NOlap::NResourceBroker::NSubscribe::TResourceContainer(std::move(result), std::move(guard))));
    }

public:
    TCSMetadataSubscriber(
        const NActors::TActorId& tabletActorId, const std::shared_ptr<NOlap::IMetadataAccessorResultProcessor>& processor, const ui64 gen)
        : TabletActorId(tabletActorId)
        , Processor(processor)
        , Generation(gen)
    {
    }
};

class TAccessorsMemorySubscriber: public NOlap::NResourceBroker::NSubscribe::ITask {
private:
    using TBase = NOlap::NResourceBroker::NSubscribe::ITask;
    std::shared_ptr<NOlap::TColumnEngineChanges> ChangeTask;
    std::shared_ptr<NOlap::TDataAccessorsRequest> Request;
    std::shared_ptr<TDataAccessorsSubscriberBase> Subscriber;
    std::shared_ptr<NOlap::NDataAccessorControl::IDataAccessorsManager> DataAccessorsManager;

    virtual void DoOnAllocationSuccess(const std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard>& guard) override {
        Subscriber->SetResourcesGuard(guard);
        Request->RegisterSubscriber(Subscriber);
        if (ChangeTask) {
            ChangeTask->SetStage(NOlap::NChanges::EStage::AskAccessors);
        }
        DataAccessorsManager->AskData(Request);
    }

public:
    TAccessorsMemorySubscriber(const ui64 memory, const TString& externalTaskId, const NOlap::NResourceBroker::NSubscribe::TTaskContext& context,
        std::shared_ptr<NOlap::TDataAccessorsRequest>&& request, const std::shared_ptr<TDataAccessorsSubscriberBase>& subscriber,
        const std::shared_ptr<NOlap::NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
        const std::shared_ptr<NOlap::TColumnEngineChanges>& changeTask)
        : TBase(0, memory, externalTaskId, context)
        , ChangeTask(changeTask)
        , Request(std::move(request))
        , Subscriber(subscriber)
        , DataAccessorsManager(dataAccessorsManager)
    {
    }
};

void TColumnShard::SetupMetadata() {
    if (TObjectCounter<TCSMetadataSubscriber>::ObjectCount()) {
        return;
    }
    std::vector<NOlap::TCSMetadataRequest> requests = TablesManager.MutablePrimaryIndex().CollectMetadataRequests();
    for (const auto& request : requests) {
        SubmitMetadataRequest(request);
    }
}

void TColumnShard::SubmitMetadataRequest(const NOlap::TCSMetadataRequest& request) {
    const ui64 memory = request.GetRequest()->PredictAccessorsMemory(TablesManager.GetPrimaryIndex()->GetVersionedIndex().GetLastSchema());
    auto task = std::make_shared<TAccessorsMemorySubscriber>(memory, request.GetRequest()->GetTaskId(), TTLTaskSubscription,
        std::shared_ptr<NOlap::TDataAccessorsRequest>(request.GetRequest()),
        std::make_shared<TCSMetadataSubscriber>(SelfId(), request.GetProcessor(), Generation()), DataAccessorsManager.GetObjectPtrVerified(),
        nullptr);
    NOlap::NResourceBroker::NSubscribe::ITask::StartResourceSubscription(ResourceSubscribeActor, task);
}

bool TColumnShard::SetupTtl() {
    const bool ttlEnabled = AppDataVerified().ColumnShardConfig.GetTTLEnabled() &&
                            NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::TTL);
    if (!ttlEnabled) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_ttl"},
            {"reason", "disabled"});
        return false;
    }
    Counters.GetCSCounters().OnSetupTtl();

    const ui64 memoryUsageLimit = HasAppData() ? AppDataVerified().ColumnShardConfig.GetTieringsMemoryLimit() : 512_MB;
    std::vector<std::shared_ptr<NOlap::TTTLColumnEngineChanges>> indexChanges =
        TablesManager.MutablePrimaryIndex().StartTtl({}, DataLocksManager, memoryUsageLimit);

    if (indexChanges.empty()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "ttl"},
            {"skipReason", "no_changes"});
        return false;
    }
    StartTtlChanges(std::move(indexChanges));
    return true;
}

void TColumnShard::StartTtlChanges(std::vector<std::shared_ptr<NOlap::TTTLColumnEngineChanges>>&& indexChanges) {
    auto actualIndexInfo = TablesManager.GetPrimaryIndex()->GetVersionedIndexReadonlyCopy();
    const ui64 tieringStageMemoryLimit = HasAppData() ? AppDataVerified().ColumnShardConfig.GetTieringStageMemoryLimit() : 1000000000;
    for (auto&& i : indexChanges) {
        i->Start(*this);
        static std::shared_ptr<NOlap::NGroupedMemoryManager::TStageFeatures> stageFeatures =
            NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildStageFeatures("TTL", tieringStageMemoryLimit);
        auto processGuard = NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildProcessGuard({ stageFeatures });
        NOlap::NDataFetcher::TRequestInput rInput(
            i->GetPortionsInfo(), actualIndexInfo, NOlap::NBlobOperations::EConsumer::TTL, i->GetTaskIdentifier(), processGuard, TabletID());
        auto env = std::make_shared<NOlap::NDataFetcher::TEnvironment>(DataAccessorsManager.GetObjectPtrVerified(), StoragesManager);
        if (i->NeedConstruction()) {
            NOlap::NDataFetcher::TPortionsDataFetcher::StartFullPortionsFetching(std::move(rInput),
                std::make_shared<TCompactionExecutor>(TabletID(), SelfId(), i, actualIndexInfo, Counters.GetIndexationCounters(),
                    TabletActivityImpl, true), env, NConveyorComposite::ESpecialTaskCategory::Compaction);
        } else {
            NOlap::NDataFetcher::TPortionsDataFetcher::StartAccessorPortionsFetching(std::move(rInput),
                std::make_shared<TCompactionExecutor>(TabletID(), SelfId(), i, actualIndexInfo, Counters.GetIndexationCounters(),
                    TabletActivityImpl, false), env, NConveyorComposite::ESpecialTaskCategory::Compaction);
        }
    }
}

void TColumnShard::SetupCleanupPortions(const NOlap::ISnapshotHolders& snapshotHolders) {
    Counters.GetCSCounters().OnSetupCleanup();
    if (!AppDataVerified().ColumnShardConfig.GetCleanupEnabled() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::Cleanup)) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_cleanup"},
            {"reason", "disabled"});
        return;
    }
    if (BackgroundController.IsCleanupPortionsActive()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup_portions"},
            {"skipReason", "in_progress"});
        Counters.GetCSCounters().OnSetupCleanupSkippedByInProgress();
        return;
    }

    const auto& pathsToDrop = TablesManager.GetPathsToDrop();
    auto changes = TablesManager.MutablePrimaryIndex().StartCleanupPortions(
        snapshotHolders, SnapshotOrdering.GetLastCompletedTx(), pathsToDrop, DataLocksManager);
    DispatchCleanup(changes);
}

void TColumnShard::DispatchCleanup(const std::shared_ptr<NOlap::TColumnEngineChanges>& changes) {
    if (!changes) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup"},
            {"skipReason", "no_changes"});
        return;
    }
    changes->Start(*this);
    if (changes->GetPortionsToAccess().empty()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, changesInfo",
            {"background", "cleanup"},
            {"changesInfo", changes->DebugString()});
        auto ev = std::make_unique<TEvPrivate::TEvWriteIndex>(changes, false);
        ev->SetPutStatus(NKikimrProto::OK);
        Send(SelfId(), ev.release());
        return;
    }
    const ui64 cleanupPortionsStageMemoryLimit =
        HasAppData() ? AppDataVerified().ColumnShardConfig.GetCleanupPortionsStageMemoryLimit() : 1000000000;
    auto actualIndexInfo = TablesManager.GetPrimaryIndex()->GetVersionedIndexReadonlyCopy();
    static std::shared_ptr<NOlap::NGroupedMemoryManager::TStageFeatures> stageFeatures =
        NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildStageFeatures("CLEANUP_PORTIONS", cleanupPortionsStageMemoryLimit);
    auto processGuard = NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::BuildProcessGuard({ stageFeatures });
    NOlap::NDataFetcher::TRequestInput rInput(changes->GetPortionsToAccess(), actualIndexInfo,
        NOlap::NBlobOperations::EConsumer::CLEANUP_PORTIONS, changes->GetTaskIdentifier(), processGuard, TabletID());
    auto env = std::make_shared<NOlap::NDataFetcher::TEnvironment>(DataAccessorsManager.GetObjectPtrVerified(), StoragesManager);
    NOlap::NDataFetcher::TPortionsDataFetcher::StartAccessorPortionsFetching(std::move(rInput),
        std::make_shared<TCompactionExecutor>(TabletID(), SelfId(), changes, actualIndexInfo, Counters.GetIndexationCounters(),
            TabletActivityImpl, false), env, NConveyorComposite::ESpecialTaskCategory::Compaction);
}

void TColumnShard::SetupCleanupTables(const NOlap::ISnapshotHolders& snapshotHolders) {
    Counters.GetCSCounters().OnSetupCleanup();
    if (BackgroundController.IsCleanupTablesActive()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup_tables"},
            {"skipReason", "in_progress"});
        return;
    }

    THashSet<TInternalPathId> pathIdsToCleanup;
    for (const auto& [dropSnapshot, pathIds] : TablesManager.GetPathsToDrop()) {
        for (const TInternalPathId pathId : pathIds) {
            if (snapshotHolders.CouldUseTable(pathId, dropSnapshot)) {
                YDB_LOG_DEBUG("",
                    {"event", "CleanupTableMetadataDeferredByActiveScan"},
                    {"pathId", pathId},
                    {"dropSnapshot", dropSnapshot.DebugString()});
                continue;
            }
            if (OperationsManager->HasWriteOperations(pathId)) {
                YDB_LOG_DEBUG("", {"event", "CleanupTableMetadataDeferredByWriteOperations"}, {"path_id", pathId});
                continue;
            }
            pathIdsToCleanup.insert(pathId);
        }
    }

    auto changes = TablesManager.MutablePrimaryIndex().StartCleanupTables(pathIdsToCleanup, DataLocksManager);
    DispatchCleanup(changes);
}

class TTxCleanupSchemasWithnoData: public TTransactionBase<TColumnShard> {
private:
    std::vector<TTablesManager::TSchemasChain> ChainsToClean;
    std::set<TTablesManager::TSchemaAddress> AddressesToFetch;
    THashMap<TTablesManager::TSchemaAddress, TSchemaPreset::TSchemaPresetVersionInfo> Fetched;

    TSchemaPreset::TSchemaPresetVersionInfo ExtractFetched(const TTablesManager::TSchemaAddress addr) {
        auto it = Fetched.find(addr);
        YDB_LOG_VERIFY(it != Fetched.end());
        auto result = std::move(it->second);
        Fetched.erase(it);
        return result;
    }

public:
    TTxCleanupSchemasWithnoData(TColumnShard* self, std::vector<TTablesManager::TSchemasChain>&& chainsToClean)
        : TBase(self)
        , ChainsToClean(std::move(chainsToClean))
    {
        for (auto&& i : ChainsToClean) {
            i.FillAddressesTo(AddressesToFetch);
        }
    }

    virtual bool Execute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        NIceDb::TNiceDb db(txc.DB);
        using SchemaPresetVersionInfo = NColumnShard::Schema::SchemaPresetVersionInfo;
        std::vector<TTablesManager::TSchemaAddress> toRemove;
        for (auto&& i : AddressesToFetch) {
            auto rowset =
                db.Table<SchemaPresetVersionInfo>().Key(i.GetPresetId(), i.GetSnapshot().GetPlanStep(), i.GetSnapshot().GetTxId()).Select();
            if (rowset.IsReady()) {
                toRemove.emplace_back(i);
                YDB_LOG_VERIFY(!rowset.EndOfSet(),
                    {"address", i.DebugString()});
                TSchemaPreset::TSchemaPresetVersionInfo info;
                Y_ABORT_UNLESS(info.ParseFromString(rowset.GetValue<Schema::SchemaPresetVersionInfo::InfoProto>()));
                Fetched.emplace(i, std::move(info));
            }
        }
        for (auto&& i : toRemove) {
            AddressesToFetch.erase(i);
        }
        if (AddressesToFetch.size()) {
            return false;
        }
        for (auto&& i : ChainsToClean) {
            std::vector<TSchemaPreset::TSchemaPresetVersionInfo> schemasProto;
            for (auto&& del : i.GetToRemove()) {
                schemasProto.emplace_back(ExtractFetched(del));
            }
            schemasProto.emplace_back(ExtractFetched(i.GetFinish()));
            auto finalProto = NOlap::TSchemaDiffView::Merge(schemasProto);
            YDB_LOG_VERIFY(schemasProto.back().HasSchema());
            *finalProto.MutableSchema() = schemasProto.back().GetSchema();

            ui32 idx = 0;
            for (auto&& del : i.GetToRemove()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                    {"event", "useless_schema_removed"},
                    {"address", del.DebugString()},
                    {"isDiff", schemasProto[idx].HasDiff()},
                    {"version", schemasProto[idx].HasDiff() ? schemasProto[idx].GetDiff().GetVersion() : schemasProto[idx].GetSchema().GetVersion()});
                ++idx;
                db.Table<SchemaPresetVersionInfo>()
                    .Key(del.GetPresetId(), del.GetSnapshot().GetPlanStep(), del.GetSnapshot().GetTxId())
                    .Delete();
            }
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "schema_updated"},
                {"address", i.GetFinish().DebugString()},
                {"newSchema", finalProto.DebugString()});
            db.Table<SchemaPresetVersionInfo>()
                .Key(i.GetFinish().GetPresetId(), i.GetFinish().GetSnapshot().GetPlanStep(), i.GetFinish().GetSnapshot().GetTxId())
                .Update(NIceDb::TUpdate<SchemaPresetVersionInfo::InfoProto>(finalProto.SerializeAsString()));
        }
        return true;
    }

    virtual void Complete(const TActorContext& /*ctx*/) override {
        NYDBTest::TControllers::GetColumnShardController()->OnCleanupSchemasFinished();
        Self->BackgroundController.OnCleanupSchemasFinished();
    }

    TTxType GetTxType() const override {
        return TXTYPE_CLEANUP_SCHEMAS;
    }
};

void TColumnShard::SetupCleanupSchemas() {
    if (!NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::CleanupSchemas)) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_schemas_cleanup"},
            {"reason", "disabled"});
        return;
    }
    if (!AppDataVerified().FeatureFlags.GetEnableCSSchemasCollapsing()) {
        return;
    }
    Counters.GetCSCounters().OnSetupCleanup();
    if (BackgroundController.IsCleanupSchemasActive()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup_schemas"},
            {"skipReason", "in_progress"});
        return;
    }
    if (!TablesManager.GetPrimaryIndexSafe().AreAllPortionsLoaded(std::nullopt)) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup_schemas"},
            {"skipReason", "portions_not_loaded"});
        return;
    }

    std::vector<TTablesManager::TSchemasChain> chainsToClean = TablesManager.ExtractSchemasToClean();
    if (chainsToClean.empty()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "Dump background, skipReason",
            {"background", "cleanup_schemas"},
            {"skipReason", "no_changes"});
        return;
    }

    BackgroundController.OnCleanupSchemasStarted();
    Execute(new TTxCleanupSchemasWithnoData(this, std::move(chainsToClean)), NActors::TActivationContext::AsActorContext());
}

void TColumnShard::SetupGC() {
    if (!NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::GC)) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_gc"},
            {"reason", "disabled"});
        return;
    }
    for (auto&& i : StoragesManager->GetStorages()) {
        auto gcTask = i.second->CreateGC();
        if (!gcTask) {
            continue;
        }
        Execute(new TTxGarbageCollectionStart(this, gcTask, i.second), NActors::TActivationContext::AsActorContext());
    }
}

void TColumnShard::Handle(TEvPrivate::TEvStartCompaction::TPtr& ev, const TActorContext& /*ctx*/) {
    // Drop an unused grant inside the actor handler so its guard can notify the priorities queue.
    auto request = ev->Release();
    StartCompaction(request->GetGuard(), request->Cpu);
}

static bool CanReportForcedCompactionComplete(const NOlap::TGranuleMeta& granule, const bool actualizeSchema) {
    return granule.GetLoadedKeyRanges().CoversAll() && !granule.GetOptimizerPlanner().NeedCompaction() &&
           (!actualizeSchema || granule.IsSchemeActualizationFinished());
}

void TColumnShard::Handle(TEvDataShard::TEvCompactTable::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    const auto pathId = TPathId::FromProto(record.GetPathId());

    const auto reply = [&](const NKikimrTxDataShard::TEvCompactTableResult::EStatus status) {
        auto response = MakeHolder<TEvDataShard::TEvCompactTableResult>(TabletID(), pathId, status);
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    };

    // Forced compaction is only supported for standalone column tables, not for column stores.
    if (TablesManager.IsStoreTablet()) {
        YDB_LOG_WARN("Forced compaction is not supported for column store",
            {"tablet", TabletID()},
            {"pathId", pathId},
            {"requestedFrom", ev->Sender});
        reply(NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        return;
    }

    if (!TablesManager.HasPrimaryIndex()) {
        YDB_LOG_WARN("Forced compaction failed, no primary index",
            {"tablet", TabletID()},
            {"pathId", pathId},
            {"requestedFrom", ev->Sender});
        reply(NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        return;
    }

    const auto internalPathId = TablesManager.ResolveInternalPathIdOptional(TSchemeShardLocalPathId::FromRawValue(pathId.LocalPathId), true);
    auto& engine = TablesManager.MutablePrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
    auto granule = internalPathId ? engine.GetGranuleOptional(*internalPathId) : nullptr;
    if (!granule) {
        YDB_LOG_WARN("Forced compaction of unknown path",
            {"tablet", TabletID()},
            {"pathId", pathId},
            {"requestedFrom", ev->Sender});
        reply(NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        return;
    }

    // no id (a pre-upgrade schemeshard): a plain compaction, a retry of the operation being served if there is one, a
    // new operation otherwise; an id on top of it is a new operation
    const std::optional<ui64> txId = record.HasTxId() ? std::optional<ui64>(record.GetTxId()) : std::nullopt;
    const bool cascade = txId && record.GetCascade();
    const bool isRetry = txId ? ForcedCompactionTxId == txId : ForcedCompactionWaiter.has_value();
    if (!isRetry) {
        // a new operation, not a retry (the schemeshard repeats the request until answered; a retry must not touch the
        // rewrite): CASCADE targets the current schema, a plain operation turns off the rewrite of a cancelled CASCADE
        ForcedCompactionTxId = txId;
        if (cascade) {
            engine.SetSchemeNeedActualization(true);
        } else if (ForcedCompactionActualizeSchema) {
            engine.SetSchemeNeedActualization(false);
        }
        ForcedCompactionActualizeSchema = cascade;
        ++ForcedCompactionOperation;
        // Everything committed so far. On a ready shard that is the end of the last step it has observed: a write without
        // a transaction may be committed past that step, but it is answered only when mediator time has reached it. A
        // restarted shard whose mediator time is not ready has observed its last planned step only, and there the
        // restored snapshot of the last such write is what covers the writes committed since.
        ForcedCompactionSnapshot =
            std::max(NOlap::TSnapshot::MaxForPlanStep(SnapshotOrdering.GetMaxObservedStep()), SnapshotOrdering.GetMaxCommittedNoTxSnapshot());
    }
    // a planner with a forced mode (tiling-s) starts it for a new operation and ignores a retry
    if (ForcedCompactionSnapshot) {
        granule->StartForcedCompaction(ForcedCompactionOperation, *ForcedCompactionSnapshot);
    }

    // the latest request supersedes the held one: a cancelled operation's waiter must not answer for the next
    ForcedCompactionWaiter.reset();

    if (CanReportForcedCompactionComplete(*granule, ForcedCompactionActualizeSchema)) {
        // nothing to do: NOT_NEEDED at once; OK is for a request that waited for some work
        YDB_LOG_DEBUG("Forced compaction not needed",
            {"tablet", TabletID()},
            {"pathId", pathId},
            {"requestedFrom", ev->Sender});
        FinishForcedCompactionActualization();
        granule->FinishForcedCompaction();
        ForcedCompactionSnapshot.reset();
        reply(NKikimrTxDataShard::TEvCompactTableResult::NOT_NEEDED);
        return;
    }

    // work left: hold the request, RecheckForcedCompactions() answers OK once it is done
    YDB_LOG_DEBUG("Forced compaction registered",
        {"tablet", TabletID()},
        {"pathId", pathId},
        {"requestedFrom", ev->Sender});
    ForcedCompactionWaiter = TForcedCompactionWaiter{ *internalPathId, ev->Sender, ev->Cookie, pathId };
    SetupCompaction({ *internalPathId });
}

void TColumnShard::RecheckForcedCompactions(const TActorContext& ctx) {
    if (!ForcedCompactionWaiter) {
        return;
    }
    if (!TablesManager.HasPrimaryIndex()) {
        return;
    }
    const auto& waiter = *ForcedCompactionWaiter;
    auto& engine = TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
    auto granule = engine.GetGranuleOptional(waiter.InternalPathId);
    std::optional<NKikimrTxDataShard::TEvCompactTableResult::EStatus> status;
    if (!granule) {
        // The table has gone away (e.g. dropped): fail the pending request.
        status = NKikimrTxDataShard::TEvCompactTableResult::FAILED;
    } else {
        // a planner rebuilt since the request (a settings change) learns the operation here; the others ignore it
        if (ForcedCompactionSnapshot) {
            granule->StartForcedCompaction(ForcedCompactionOperation, *ForcedCompactionSnapshot);
        }
        if (CanReportForcedCompactionComplete(*granule, ForcedCompactionActualizeSchema)) {
            status = NKikimrTxDataShard::TEvCompactTableResult::OK;
        }
    }
    if (!status) {
        return;
    }
    YDB_LOG_DEBUG("Forced compaction finished",
        {"tablet", TabletID()},
        {"pathId", waiter.SchemePathId},
        {"status", (int)*status},
        {"replyTo", waiter.Sender});
    auto response = MakeHolder<TEvDataShard::TEvCompactTableResult>(TabletID(), waiter.SchemePathId, *status);
    ctx.Send(waiter.Sender, response.Release(), 0, waiter.Cookie);
    FinishForcedCompactionActualization();   // the request is over whatever the answer
    if (granule) {
        granule->FinishForcedCompaction();
    }
    ForcedCompactionSnapshot.reset();
    ForcedCompactionWaiter.reset();
}

void TColumnShard::FinishForcedCompactionActualization() {
    if (ForcedCompactionActualizeSchema) {
        ForcedCompactionActualizeSchema = false;
        TablesManager.MutablePrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>().SetSchemeNeedActualization(false);
    }
}

void TColumnShard::Handle(TEvPrivate::TEvMetadataAccessorsInfo::TPtr& ev, const TActorContext& /*ctx*/) {
    YDB_LOG_VERIFY(ev->Get()->GetGeneration() == Generation(),
        {"ev", ev->Get()->GetGeneration()},
        {"tablet", Generation()});
    ev->Get()->GetProcessor()->ApplyResult(
        ev->Get()->ExtractResult(), TablesManager.MutablePrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>());
    SetupMetadata();
}

void TColumnShard::Handle(TEvPrivate::TEvGarbageCollectionFinished::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxGarbageCollectionFinished(this, ev->Get()->Action), ctx);
}

void TColumnShard::Die(const TActorContext& ctx) {
    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "tablet_die"});
    YDB_LOG_VERIFY(TabletActivityImpl->Dec() == 0);
    CleanupActors(ctx);
    NTabletPipe::CloseAndForgetClient(SelfId(), StatsReportPipe);
    MediatorTime.Unregister(ctx);
    NYDBTest::TControllers::GetColumnShardController()->OnTabletStopped(*this);
    Send(SpaceWatcherId, new NActors::TEvents::TEvPoison);
    Send(NOverload::TOverloadManagerServiceOperator::MakeServiceId(),
        std::make_unique<NOverload::TEvOverloadColumnShardDied>(
            NOverload::TColumnShardInfo{ .ColumnShardId = SelfId(), .TabletId = TabletID() }));
    IActor::Die(ctx);
}

void TColumnShard::Handle(NActors::TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
    ui32 eventType = ev->Get()->SourceType;
    switch (eventType) {
        case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
            YDB_LOG_WARN("",
                {"event", "failed_to_deliver_config_subscription_request"});
            ctx.Schedule(TDuration::Seconds(1), new TEvPrivate::TEvRetryConfigSubscription());
            break;
        case NConsole::TEvConsole::EvConfigNotificationResponse:
            YDB_LOG_ERROR("",
                {"event", "failed_to_deliver_config_notification_response"});
            break;
        case NOlap::NDataSharing::NEvents::TEvSendDataFromSource::EventType:
        case NOlap::NDataSharing::NEvents::TEvAckDataToSource::EventType:
        case NOlap::NDataSharing::NEvents::TEvApplyLinksModification::EventType:
        case NOlap::NDataSharing::NEvents::TEvStartToSource::EventType:
        case NOlap::NDataSharing::NEvents::TEvAckFinishToSource::EventType:
        case NOlap::NDataSharing::NEvents::TEvFinishedFromSource::EventType:
            SharingSessionsManager->InitializeEventsExchange(*this, ev->Cookie);
            break;
    }
}

void TColumnShard::Handle(TEvTxProcessing::TEvReadSet::TPtr& ev, const TActorContext& ctx) {
    auto& txController = GetProgressTxController();
    const ui64 txId = ev->Get()->Record.GetTxId();
    const ui64 tabletDest = ev->Get()->Record.GetTabletProducer();
    const ui64 seqNo = ev->Get()->Record.GetSeqno();

    auto op = txController.GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(txId, ETxOperatorStatus::Any, /*optional*/ true);
    if (!op) {
        YDB_LOG_DEBUG("",
            {"event", "read_set_ignored"},
            {"proto", ev->Get()->Record.DebugString()});
        TEvWriteCommitSyncTransactionOperator::SendBrokenFlagAck(*this, ev->Get()->Record.GetStep(), txId, tabletDest, seqNo);
        return;
    }
    YDB_LOG_DEBUG("",
        {"event", "read_set"},
        {"proto", ev->Get()->Record.DebugString()},
        {"lockId", op->GetLockId()});

    NKikimrTx::TReadSetData data;
    YDB_LOG_VERIFY(data.ParseFromArray(ev->Get()->Record.GetReadSet().data(), ev->Get()->Record.GetReadSet().size()));
    auto tx = op->CreateReceiveBrokenFlagTx(*this, tabletDest, seqNo, data.GetDecision() != NKikimrTx::TReadSetData::DECISION_COMMIT);
    Execute(tx.release(), ctx);
}

void TColumnShard::Handle(TEvTxProcessing::TEvReadSetAck::TPtr& ev, const TActorContext& ctx) {
    auto& txController = GetProgressTxController();
    const ui64 txId = ev->Get()->Record.GetTxId();
    auto op = txController.GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(txId, ETxOperatorStatus::Any, /*optional*/ true);
    if (!op) {
        YDB_LOG_DEBUG("",
            {"event", "missed_read_set_ack"},
            {"proto", ev->Get()->Record.DebugString()},
            {"txId", ev->Get()->Record.GetTxId()});
        return;
    }
    YDB_LOG_DEBUG("",
        {"event", "read_set_ack"},
        {"proto", ev->Get()->Record.DebugString()},
        {"lockId", op->GetLockId()});

    auto tx = op->CreateReceiveResultAckTx(*this, ev->Get()->Record.GetTabletConsumer());
    Execute(tx.release(), ctx);
}

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvProposeFromInitiator::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvProposeFromInitiator"});
    auto reqSession = std::make_shared<NOlap::NDataSharing::TDestinationSession>();
    auto conclusion = reqSession->DeserializeDataFromProto(
        ev->Get()->Record.GetSession(), TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>());
    if (!conclusion) {
        if (!reqSession->GetInitiatorController()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "cannot_parse_start_data_sharing_from_initiator"});
        } else {
            reqSession->GetInitiatorController().ProposeError(ev->Get()->Record.GetSession().GetSessionId(), conclusion.GetErrorMessage());
        }
        return;
    }

    auto currentSession = SharingSessionsManager->GetDestinationSession(reqSession->GetSessionId());
    if (currentSession) {
        reqSession->GetInitiatorController().ProposeError(ev->Get()->Record.GetSession().GetSessionId(), "Session exists already");
        return;
    }

    auto txConclusion = SharingSessionsManager->ProposeDestSession(this, reqSession);
    Execute(txConclusion.release(), ctx);
}

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvConfirmFromInitiator::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvConfirmFromInitiator"});
    auto currentSession = SharingSessionsManager->GetDestinationSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"process", "BlobsSharing"},
            {"event", "TEvStartFromInitiator"},
            {"problem", "not_exists_session"},
            {"sessionId", ev->Get()->Record.GetSessionId()});
        return;
    }
    if (currentSession->IsConfirmed()) {
        currentSession->GetInitiatorController().ConfirmSuccess(ev->Get()->Record.GetSessionId());
    } else {
        auto txConclusion = SharingSessionsManager->ConfirmDestSession(this, currentSession);
        Execute(txConclusion.release(), ctx);
    }
}

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvStartToSource::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvStartToSource"});
    auto reqSession = std::make_shared<NOlap::NDataSharing::TSourceSession>((NOlap::TTabletId)TabletID());
    reqSession->DeserializeFromProto(ev->Get()->Record.GetSession(), {}, {}).Validate();

    auto currentSession = SharingSessionsManager->GetSourceSession(reqSession->GetSessionId());
    if (currentSession) {
        YDB_LOG_VERIFY(currentSession->IsEqualTo(*reqSession),
            {"sessionCurrent", currentSession->DebugString()},
            {"sessionNew", reqSession->DebugString()});
        return;
    }

    auto txConclusion = SharingSessionsManager->InitializeSourceSession(this, reqSession);
    Execute(txConclusion.release(), ctx);
};

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvSendDataFromSource::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvSendDataFromSource"});
    auto currentSession = SharingSessionsManager->GetDestinationSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }

    // in current implementation the next loop will crash if schemas will be sent in the same package with the data, so adding this verify to ensure consistent behaviour
    YDB_LOG_VERIFY(ev->Get()->Record.GetPathIdData().empty() || ev->Get()->Record.GetSchemeHistory().empty(),
        {"reason", "can not send schemas and data in the same package"});

    THashMap<TInternalPathId, NOlap::NDataSharing::NEvents::TPathIdData> dataByPathId;
    TBlobGroupSelector dsGroupSelector(Info());
    for (auto&& i : ev->Get()->Record.GetPathIdData()) {
        auto data = NOlap::NDataSharing::NEvents::TPathIdData::BuildFromProto(
            i, TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>().GetVersionedIndex(), dsGroupSelector);
        YDB_LOG_VERIFY(data.IsSuccess(),
            {"error", data.GetErrorMessage()});
        YDB_LOG_VERIFY(dataByPathId.emplace(TInternalPathId::FromProto(i), data.DetachResult()).second);
    }

    const auto& schemeHistoryProto = ev->Get()->Record.GetSchemeHistory();

    std::vector<NOlap::TSchemaPresetVersionInfo> schemas;

    for (auto&& i : schemeHistoryProto) {
        schemas.emplace_back(i);
    }

    auto txConclusion = currentSession->ReceiveData(this, std::move(dataByPathId), std::move(schemas), ev->Get()->Record.GetPackIdx(),
        (NOlap::TTabletId)ev->Get()->Record.GetSourceTabletId(), currentSession);
    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_received_data"});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event",
            {"event", "on_received_data"});
        Execute(txConclusion->release(), ctx);
    }
};

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvAckDataToSource::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvAckDataToSource"});
    auto currentSession = SharingSessionsManager->GetSourceSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }

    auto txConclusion = currentSession->AckData(this, ev->Get()->Record.GetPackIdx(), currentSession);
    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_ack_data"});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event",
            {"event", "on_ack_data"});
        Execute(txConclusion->release(), ctx);
    }
};

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvAckFinishToSource::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvAckFinishToSource"});
    auto currentSession = SharingSessionsManager->GetSourceSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }

    auto txConclusion = currentSession->AckFinished(this, currentSession);
    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_ack_finish"});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event",
            {"event", "on_ack_finish"});
        Execute(txConclusion->release(), ctx);
    }
};

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvFinishedFromSource::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvFinishedFromSource"});
    auto currentSession = SharingSessionsManager->GetDestinationSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }

    auto txConclusion = currentSession->ReceiveFinished(this, (NOlap::TTabletId)ev->Get()->Record.GetSourceTabletId(), currentSession);
    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_finished_data"},
            {"error", txConclusion.GetErrorMessage()});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event",
            {"event", "on_finished_data"});
        Execute(txConclusion->release(), ctx);
    }
};

class TPortionConstructorV2 {
private:
    YDB_READONLY_DEF(NOlap::TPortionInfo::TConstPtr, PortionInfo);
    std::optional<NOlap::TColumnChunkLoadContextV2> Records;
    std::optional<std::vector<NOlap::TIndexChunkLoadContext>> Indexes;

public:
    TPortionConstructorV2(const NOlap::TPortionInfo::TConstPtr& portionInfo)
        : PortionInfo(portionInfo)
    {
        YDB_LOG_VERIFY(PortionInfo);
    }

    void SetRecords(NOlap::TColumnChunkLoadContextV2&& records) {
        YDB_LOG_VERIFY(!Records);
        Records = std::move(records);
    }

    void SetIndexes(std::vector<NOlap::TIndexChunkLoadContext>&& indexes) {
        YDB_LOG_VERIFY(!Indexes);
        Indexes = std::move(indexes);
    }

    std::shared_ptr<NOlap::TPortionDataAccessor> BuildAccessor() {
        YDB_LOG_VERIFY(PortionInfo);
        YDB_LOG_VERIFY(Records,
            {"portionId", PortionInfo->GetPortionId()},
            {"pathId", PortionInfo->GetPathId()});
        YDB_LOG_VERIFY(Indexes,
            {"portionId", PortionInfo->GetPortionId()},
            {"pathId", PortionInfo->GetPathId()});
        return NOlap::TPortionAccessorConstructor::BuildForLoading(std::move(PortionInfo), Records->CreateBuildInfo(), std::move(*Indexes));
    }
};

class TAccessorsParsingTask: public NConveyor::ITask {
private:
    std::shared_ptr<NOlap::NDataAccessorControl::IAccessorCallback> FetchCallback;
    std::vector<TPortionConstructorV2> Portions;

    virtual void DoExecute(const std::shared_ptr<ITask>& /*taskPtr*/) override {
        TMemoryProfileGuard mpg("TAccessorsParsingTask::Execute");
        std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>> accessors;
        accessors.reserve(Portions.size());
        for (auto&& i : Portions) {
            accessors.emplace_back(i.BuildAccessor());
        }
        FetchCallback->OnAccessorsFetched(std::move(accessors));
    }

    virtual void DoOnCannotExecute(const TString& reason) override {
        YDB_LOG_VERIFY(false,
            {"cannotParseMetadataReason", reason});
    }

public:
    virtual TString GetTaskClassIdentifier() const override {
        return "ASKED_METADATA_PARSER";
    }

    TAccessorsParsingTask(
        const std::shared_ptr<NOlap::NDataAccessorControl::IAccessorCallback>& callback, std::vector<TPortionConstructorV2>&& portions)
        : FetchCallback(callback)
        , Portions(std::move(portions))
    {
    }
};

class TTxAskPortionChunks: public TTransactionBase<TColumnShard> {
private:
    using TBase = TTransactionBase<TColumnShard>;
    std::shared_ptr<NOlap::NDataAccessorControl::IAccessorCallback> FetchCallback;
    THashMap<TInternalPathId, NOlap::NDataAccessorControl::TPortionsByConsumer> PortionsByPath;
    TInstant StartTime;

    bool Precharge(NIceDb::TNiceDb& db) const {
        // Request pages for the whole batch before decoding any portion metadata.
        bool ready = true;
        for (auto&& i : PortionsByPath) {
            const auto granule = Self->GetIndexAs<NOlap::TColumnEngineForLogs>().GetGranuleOptional(i.first);
            if (!granule) {
                continue;
            }

            for (auto&& c : i.second.GetConsumers()) {
                for (auto&& portion : c.second.GetPortions(*granule)) {
                    const ui64 p = portion->GetPortionId();
                    ready &= db.Table<NColumnShard::Schema::IndexColumnsV2>().Key(i.first.GetRawValue(), p).Precharge();
                    if (portion->GetSchema(Self->GetIndexAs<NOlap::TColumnEngineForLogs>().GetVersionedIndex())->GetIndexesCount()) {
                        ready &= db.Table<NColumnShard::Schema::IndexIndexes>().Prefix(i.first.GetRawValue(), p).Precharge();
                    }
                }
            }
        }
        return ready;
    }

public:
    TTxAskPortionChunks(TColumnShard* self, const std::shared_ptr<NOlap::NDataAccessorControl::IAccessorCallback>& fetchCallback,
        THashMap<TInternalPathId, NOlap::NDataAccessorControl::TPortionsByConsumer>&& portions)
        : TBase(self)
        , FetchCallback(fetchCallback)
        , PortionsByPath(std::move(portions))
        , StartTime(TInstant::Now())
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        TInstant startTransactionTime = TInstant::Now();
        NIceDb::TNiceDb db(txc.DB);
        if (!Precharge(db)) {
            return false;
        }

        // Partial metadata must not survive retries: cleanup can remove a portion between attempts.
        std::vector<TPortionConstructorV2> constructors;
        TBlobGroupSelector selector(Self->Info());
        YDB_LOG_CREATE_CONTEXT(
            {"event", "TTxAskPortionChunks::Execute"});
        for (auto&& i : PortionsByPath) {
            const auto granule = Self->GetIndexAs<NOlap::TColumnEngineForLogs>().GetGranuleOptional(i.first);
            if (!granule) {
                continue;
            }

            for (auto&& c : i.second.GetConsumers()) {
                YDB_LOG_CREATE_CONTEXT(
                    {"consumer", c.first},
                    {"pathId", i.first});
                YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump size",
                    {"size", c.second.GetPortionsCount()});
                for (auto&& portion : c.second.GetPortions(*granule)) {
                    const ui64 p = portion->GetPortionId();
                    auto& constructor = constructors.emplace_back(portion);
                    {
                        auto rowset = db.Table<NColumnShard::Schema::IndexColumnsV2>().Key(i.first.GetRawValue(), p).Select();
                        if (!rowset.IsReady()) {
                            return false;
                        }
                        YDB_LOG_VERIFY(!rowset.EndOfSet(),
                            {"pathId", i.first},
                            {"portionId", p},
                            {"debug", portion->DebugString(true)});
                        NOlap::TColumnChunkLoadContextV2 info(rowset, selector);
                        constructor.SetRecords(std::move(info));
                    }
                    if (!portion->GetSchema(Self->GetIndexAs<NOlap::TColumnEngineForLogs>().GetVersionedIndex())->GetIndexesCount()) {
                        constructor.SetIndexes({});
                    } else {
                        auto rowset = db.Table<NColumnShard::Schema::IndexIndexes>().Prefix(i.first.GetRawValue(), p).Select();
                        if (!rowset.IsReady()) {
                            return false;
                        }
                        std::vector<NOlap::TIndexChunkLoadContext> indexes;
                        while (!rowset.EndOfSet()) {
                            indexes.emplace_back(NOlap::TIndexChunkLoadContext(rowset, &selector));
                            if (!rowset.Next()) {
                                return false;
                            }
                        }
                        constructor.SetIndexes(std::move(indexes));
                    }
                }
            }
        }

        YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump stage",
            {"stage", "finished"});
        NConveyorComposite::TScanServiceOperator::SendTaskToExecute(
            std::make_shared<TAccessorsParsingTask>(FetchCallback, std::move(constructors)), 0);
        TDuration transactionTime = TInstant::Now() - startTransactionTime;
        TDuration totalTime = TInstant::Now() - StartTime;
        LWPROBE(TxAskPortionChunks, Self->TabletID(), transactionTime, totalTime, PortionsByPath.size());
        return true;
    }

    void Complete(const TActorContext& /*ctx*/) override {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ASK_PORTION_METADATA;
    }
};

void TColumnShard::Handle(NColumnShard::TEvPrivate::TEvAskTabletDataAccessors::TPtr& ev, const TActorContext& /*ctx*/) {
    Execute(new TTxAskPortionChunks(this, ev->Get()->GetCallback(), std::move(ev->Get()->DetachPortions())));
}

void TColumnShard::Handle(NColumnShard::TEvPrivate::TEvAskColumnData::TPtr& ev, const TActorContext& /*ctx*/) {
    class TExecutor: public NOlap::NDataFetcher::IFetchCallback {
    private:
        std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<NOlap::NGeneralCache::TColumnDataCachePolicy>> CacheCallback;
        NOlap::TPortionAddress Portion;
        TActorId Owner;
        NOlap::ISnapshotSchema::TPtr Schema;

        virtual bool IsAborted() const override {
            return false;
        }

        virtual TString GetClassName() const override {
            return "ColumnData";
        }

        virtual void DoOnFinished(NOlap::NDataFetcher::TCurrentContext&& context) override {
            THashMap<NOlap::NGeneralCache::TGlobalColumnAddress, NOlap::NGeneralCache::TColumnDataCachePolicy::TObject> result;

            auto portionsData = context.ExtractAssembledData();
            YDB_LOG_VERIFY(portionsData.size() == 1);
            std::shared_ptr<NArrow::TGeneralContainer> container = std::make_shared<NArrow::TGeneralContainer>(std::move(portionsData.front()));
            {
                for (const ui32 columnId : Schema->GetColumnIds()) {
                    auto address = NOlap::NGeneralCache::TGlobalColumnAddress(Owner, Portion, columnId);
                    auto columnData = container->GetAccessorByNameVerified(Schema->GetFieldByColumnIdVerified(columnId)->name());
                    YDB_LOG_VERIFY(Schema->GetFieldByColumnIdVerified(columnId)->type()->Equals(columnData->GetDataType()),
                        {"schema", Schema->GetFieldByColumnIdVerified(columnId)->ToString()},
                        {"data", columnData->GetDataType()->ToString()});
                    YDB_LOG_VERIFY(result.emplace(address, columnData).second);
                }
            }

            CacheCallback->OnReceiveData(Owner, std::move(result), {}, {});
        }

        virtual void DoOnError(const TString& errorMessage) override {
            THashMap<NOlap::NGeneralCache::TGlobalColumnAddress, TString> errorAddresses;
            for (const ui32 columnId : Schema->GetColumnIds()) {
                errorAddresses.emplace(NOlap::NGeneralCache::TGlobalColumnAddress(Owner, Portion, columnId), errorMessage);
            }
            CacheCallback->OnReceiveData(Owner, {}, {}, std::move(errorAddresses));
        }

    public:
        TExecutor(const std::shared_ptr<NKikimr::NGeneralCache::NSource::IObjectsProcessor<NOlap::NGeneralCache::TColumnDataCachePolicy>>&
                      cacheCallback, const NOlap::TPortionAddress& portion, const TActorId& owner, const NOlap::ISnapshotSchema::TPtr& schema)
            : CacheCallback(cacheCallback)
            , Portion(portion)
            , Owner(owner)
            , Schema(schema)
        {
        }
    };

    for (const auto& [portion, columns] : ev->Get()->GetRequests()) {
        const NOlap::TPortionAddress& address = portion.GetPortionAddress();
        auto actualIndexInfo = TablesManager.GetPrimaryIndex()->GetVersionedIndexReadonlyCopy();
        const auto granule = TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>().GetGranuleOptional(address.GetPathId());
        const auto portionInfo = granule ? granule->GetPortionOptional(address.GetPortionId(), false) : nullptr;
        if (!portionInfo) {
            // The request may outlive the scan that made it, and cleanup may have dropped the portion by now.
            YDB_LOG_WARN("",
                {"event", "column_data_for_missing_portion"},
                {"portion", address.DebugString()},
                {"consumer", portion.GetConsumer()});
            THashMap<NOlap::NGeneralCache::TGlobalColumnAddress, TString> errorAddresses;
            for (const ui32 columnId : columns) {
                errorAddresses.emplace(NOlap::NGeneralCache::TGlobalColumnAddress(SelfId(), address, columnId),
                    TStringBuilder() << "portion " << address.DebugString() << " not found");
            }
            ev->Get()->GetCallback()->OnReceiveData(SelfId(), {}, {}, std::move(errorAddresses));
            continue;
        }
        NOlap::NDataFetcher::TRequestInput rInput({ portionInfo }, actualIndexInfo, portion.GetConsumer(), "", nullptr, TabletID());
        auto env = std::make_shared<NOlap::NDataFetcher::TEnvironment>(DataAccessorsManager.GetObjectPtrVerified(), StoragesManager);

        NOlap::NDataFetcher::TPortionsDataFetcher::StartAssembledColumnsFetchingNoAllocation(std::move(rInput),
            std::make_shared<NOlap::NReader::NCommon::TColumnsSetIds>(columns),
            std::make_shared<TExecutor>(ev->Get()->GetCallback(), address, SelfId(),
                std::make_shared<NOlap::TFilteredSnapshotSchema>(portionInfo->GetSchema(*actualIndexInfo), columns)), env,
            NConveyorComposite::ESpecialTaskCategory::Deduplication);
    }
}

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvAckFinishFromInitiator::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvAckFinishFromInitiator"});
    auto currentSession = SharingSessionsManager->GetDestinationSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }

    auto txConclusion = currentSession->AckInitiatorFinished(this, currentSession);
    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_initiator_ack_finished_data"});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event",
            {"event", "on_initiator_ack_finished_data"});
        Execute(txConclusion->release(), ctx);
    }
};

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvApplyLinksModification::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvApplyLinksModification"},
        {"info", ev->Get()->Record.DebugString()});
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", TabletID()},
        {"event", "TEvChangeBlobsOwning"});

    auto task = std::make_shared<NOlap::NDataSharing::TTaskForTablet>((NOlap::TTabletId)TabletID());
    auto parsed = task->DeserializeFromProto(ev->Get()->Record.GetTask());
    YDB_LOG_VERIFY(!!parsed,
        {"error", parsed.GetErrorMessage()});

    YDB_LOG_VERIFY(task->GetTabletId() == (NOlap::TTabletId)TabletID());
    auto txConclusion = task->BuildModificationTransaction(this, (NOlap::TTabletId)ev->Get()->Record.GetInitiatorTabletId(),
        ev->Get()->Record.GetSessionId(), ev->Get()->Record.GetPackIdx(), task);
    YDB_LOG_VERIFY(!!txConclusion,
        {"error", txConclusion.GetErrorMessage()});
    Execute(txConclusion->release(), ctx);
}

void TColumnShard::Handle(NOlap::NDataSharing::NEvents::TEvApplyLinksModificationFinished::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvApplyLinksModificationFinished"});
    auto currentSession = SharingSessionsManager->GetSourceSession(ev->Get()->Record.GetSessionId());
    if (!currentSession) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "ignore_inactual_sharing_session"},
            {"sesionId", ev->Get()->Record.GetSessionId()});
        return;
    }
    const NOlap::TTabletId modifiedTabletId = (NOlap::TTabletId)ev->Get()->Record.GetModifiedTabletId();
    auto txConclusion = currentSession->AckLinks(this, modifiedTabletId, ev->Get()->Record.GetPackIdx(), currentSession);

    if (!txConclusion) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "skip_change_links_finish"},
            {"error", txConclusion.GetErrorMessage()},
            {"tabletId", modifiedTabletId});
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event, tabletId",
            {"event", "on_change_links_finish"},
            {"tabletId", modifiedTabletId});
        Execute(txConclusion->release(), ctx);
    }
}

void TColumnShard::Handle(TAutoPtr<TEventHandle<NOlap::NBackground::TEvExecuteGeneralLocalTransaction>>& ev, const TActorContext& ctx) {
    Execute(ev->Get()->ExtractTransaction().release(), ctx);
}

void TColumnShard::Handle(NOlap::NBackground::TEvRemoveSession::TPtr& ev, const TActorContext& ctx) {
    auto txRemove = BackgroundSessionsManager->TxRemove(ev->Get()->GetClassName(), ev->Get()->GetIdentifier());
    YDB_LOG_VERIFY(!!txRemove);
    Execute(txRemove.release(), ctx);
}

void TColumnShard::Handle(NOlap::NBlobOperations::NEvents::TEvDeleteSharedBlobs::TPtr& ev, const TActorContext& ctx) {
    if (SharingSessionsManager->IsSharingInProgress()) {
        ctx.Send(NActors::ActorIdFromProto(ev->Get()->Record.GetSourceActorId()),
            new NOlap::NBlobOperations::NEvents::TEvDeleteSharedBlobsFinished(
                (NOlap::TTabletId)TabletID(), NKikimrColumnShardBlobOperationsProto::TEvDeleteSharedBlobsFinished::DestinationCurrenlyLocked));
        for (auto&& i : ev->Get()->Record.GetBlobIds()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS, "Dump event, blobId, fromTablet",
                {"event", "sharing_in_progress"},
                {"blobId", i},
                {"fromTablet", ev->Get()->Record.GetSourceTabletId()});
        }

        return;
    }

    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"process", "BlobsSharing"},
        {"event", "TEvDeleteSharedBlobs"});
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", TabletID()},
        {"event", "TEvDeleteSharedBlobs"});
    NOlap::TTabletsByBlob blobs;
    for (auto&& i : ev->Get()->Record.GetBlobIds()) {
        auto blobId = NOlap::TUnifiedBlobId::BuildFromString(i, nullptr);
        YDB_LOG_VERIFY(!!blobId,
            {"problem", blobId.GetErrorMessage()});
        YDB_LOG_VERIFY(blobs.Add((NOlap::TTabletId)ev->Get()->Record.GetSourceTabletId(), blobId.DetachResult()));
    }
    Execute(new TTxRemoveSharedBlobs(
                this, blobs, NActors::ActorIdFromProto(ev->Get()->Record.GetSourceActorId()), ev->Get()->Record.GetStorageId()), ctx);
}

void TColumnShard::ActivateTiering(const TInternalPathId pathId, const THashSet<NTiers::TExternalStorageId>& usedTiers) {
    YDB_LOG_VERIFY(Tiers);
    Tiers->ActivateTiers(usedTiers, true);
    OnTieringModified(pathId);
}

STFUNC(TColumnShard::StateWork) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", TabletID()},
        {"selfId", SelfId()},
        {"ev", ev->GetTypeName()});
    TRACE_EVENT(NKikimrServices::TX_COLUMNSHARD);

    switch (ev->GetTypeRewrite()) {
        HFunc(TEvTxProcessing::TEvReadSet, Handle);
        HFunc(TEvTxProcessing::TEvReadSetAck, Handle);

        HFunc(TEvTabletPipe::TEvClientConnected, Handle);
        HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        HFunc(TEvTabletPipe::TEvServerConnected, Handle);
        HFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
        HFunc(TEvColumnShard::TEvProposeTransaction, Handle);
        HFunc(TEvColumnShard::TEvCheckPlannedTransaction, Handle);
        HFunc(TEvDataShard::TEvCancelTransactionProposal, Handle);
        HFunc(TEvColumnShard::TEvNotifyTxCompletion, Handle);
        HFunc(TEvDataShard::TEvKqpScan, Handle);
        HFunc(TEvColumnShard::TEvInternalScan, Handle);
        HFunc(TEvTxProcessing::TEvPlanStep, Handle);
        HFunc(TEvPrivate::TEvWriteBlobsResult, Handle);
        HFunc(TEvPrivate::TEvUpdateChannelApproximateFreeSpace, Handle);
        HFunc(TEvPrivate::TEvStartCompaction, Handle);
        HFunc(TEvPrivate::TEvMetadataAccessorsInfo, Handle);
        HFunc(TEvMoveData::TEvBatch, Handle);
        HFunc(TEvMoveData::TEvCheckLocalDbVacuumCompletion, Handle);
        HFunc(TEvFindEmptyHistoryIntervals::TEvScanFinished, Handle);
        HFunc(NPrivateEvents::NWrite::TEvWritePortionResult, Handle);
        HFunc(NOlap::TEvPassWriteGate, Handle);

        HFunc(TEvMediatorTimecast::TEvRegisterTabletResult, Handle);
        HFunc(TEvMediatorTimecast::TEvNotifyPlanStep, Handle);
        HFunc(TEvMediatorTimecast::TEvSubscribeReadStepResult, Handle);
        HFunc(TEvPrivate::TEvWriteIndex, Handle);
        HFunc(TEvPrivate::TEvScanStats, Handle);
        HFunc(TEvPrivate::TEvReadFinished, Handle);
        HFunc(TEvPrivate::TEvPeriodicWakeup, Handle);
        HFunc(NActors::TEvents::TEvWakeup, Handle);
        HFunc(TEvPrivate::TEvPingSnapshotsUsage, Handle);
        HFunc(NLocalDbBackup::TEvStartBackup, Handle);
        HFunc(NLocalDbBackup::TEvCancelBackup, Handle);
        hFunc(TEvPrivate::TEvPrefetchPortionsMetadata, Handle);
        hFunc(TEvPrivate::TEvReportBaseStatistics, Handle);
        hFunc(TEvPrivate::TEvReportExecutorStatistics, Handle);
        HFunc(NEvents::TDataEvents::TEvWrite, Handle);
        HFunc(TEvPrivate::TEvWriteDraft, Handle);
        HFunc(TEvPrivate::TEvGarbageCollectionFinished, Handle);
        HFunc(TEvPrivate::TEvTieringModified, Handle);

        HFunc(NActors::TEvents::TEvUndelivered, Handle);

        HFunc(NOlap::NBlobOperations::NEvents::TEvDeleteSharedBlobs, Handle);
        HFunc(NOlap::NBackground::TEvExecuteGeneralLocalTransaction, Handle);
        HFunc(NOlap::NBackground::TEvRemoveSession, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvApplyLinksModification, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvApplyLinksModificationFinished, Handle);

        HFunc(NOlap::NDataSharing::NEvents::TEvProposeFromInitiator, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvConfirmFromInitiator, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvStartToSource, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvSendDataFromSource, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvAckDataToSource, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvFinishedFromSource, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvAckFinishToSource, Handle);
        HFunc(NOlap::NDataSharing::NEvents::TEvAckFinishFromInitiator, Handle);
        HFunc(NColumnShard::TEvPrivate::TEvAskTabletDataAccessors, Handle);
        HFunc(NColumnShard::TEvPrivate::TEvAskColumnData, Handle);
        HFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle);
        HFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable, Handle);
        HFunc(TEvColumnShard::TEvOverloadUnsubscribe, Handle);
        HFunc(NLongTxService::TEvLongTxService::TEvLockStatus, Handle);
        HFunc(TEvDataShard::TEvCancelBackup, Handle);
        HFunc(TEvDataShard::TEvCancelRestore, Handle);
        HFunc(TEvDataShard::TEvCompactTable, Handle);
        HFunc(TEvTablet::TEvMoveData, Handle);

        hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        hFunc(TEvPrivate::TEvRetryConfigSubscription, Handle);

        default:
            if (!HandleDefaultEvents(ev, SelfId())) {
                YDB_LOG_WARN("TColumnShard.StateWork at unhandled event",
                    {"tabletID", TabletID()},
                    {"type", ev->GetTypeName()},
                    {"event", ev->ToString()});
            }
            break;
    }
}

void TColumnShard::Enqueue(STFUNC_SIG) {
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
        {"tabletId", TabletID()},
        {"selfId", SelfId()},
        {"process", "Enqueue"},
        {"ev", ev->GetTypeName()});
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvPrivate::TEvTieringModified, HandleInit);
        HFunc(TEvPrivate::TEvNormalizerResult, Handle);
        HFunc(TEvPrivate::TEvAskTabletDataAccessors, Handle);
        HFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle);
        HFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable, Handle);
        HFunc(TEvColumnShard::TEvNotifyTxCompletion, Handle);
        hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
        hFunc(TEvPrivate::TEvRetryConfigSubscription, Handle);
        HFunc(NActors::TEvents::TEvUndelivered, Handle);
        default:
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "unexpected event in enqueue"});
            return NTabletFlatExecutor::TTabletExecutedFlat::Enqueue(ev);
    }
}

void TColumnShard::OnTieringModified(const std::optional<TInternalPathId> pathId) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "Dump event, pathId",
        {"event", "OnTieringModified"},
        {"pathId", pathId});
    StoragesManager->OnTieringModified(Tiers);
    if (TablesManager.HasPrimaryIndex()) {
        if (pathId) {
            TablesManager.MutablePrimaryIndex().OnTieringModified(TablesManager.GetTableTtl(*pathId), *pathId);
        } else {
            TablesManager.MutablePrimaryIndex().OnTieringModified(TablesManager.GetTtl());
        }
    }
}

const NKikimr::NColumnShard::NTiers::TManager* TColumnShard::GetTierManagerPointer(const TString& tierId) const {
    Y_ABORT_UNLESS(!!Tiers);
    return Tiers->GetManagerOptional(NTiers::TExternalStorageId::FromString(tierId));
}

}   // namespace NKikimr::NColumnShard
