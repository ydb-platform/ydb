#include <ydb/core/base/counters.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/tablet/tablet_metrics.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/predicate/filter.h>
#include <ydb/core/tx/columnshard/engines/protos/essential_stats.pb.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/transactions/operators/ev_write/sync.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/wrappers/fake_storage.h>

#include <yql/essentials/ast/yql_ast_escaping.h>

#include <functional>
#include <inttypes.h>

namespace NKikimr {

using namespace NColumnShard;
using namespace NTxUT;

namespace {

class TDefaultTestsController: public NKikimr::NYDBTest::NColumnShard::TController {
public:
    std::function<void(const TColumnShard&)> OnTabletInit;
    ui64 CommitPreparationsFinished = 0;
    mutable ui64 OptimizedEvictionChecks = 0;
    mutable ui64 UnoptimizedEvictionChecks = 0;
    THashMap<TString, NTiers::TTierConfig> OverrideTiers;

    THashMap<TString, NTiers::TTierConfig> GetOverrideTierConfigs() const override {
        return OverrideTiers;
    }

    bool CheckPortionForEvict(const NOlap::TPortionInfo& portion) const override {
        if (portion.HasRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized)) {
            ++OptimizedEvictionChecks;
        } else {
            ++UnoptimizedEvictionChecks;
        }
        return TController::CheckPortionForEvict(portion);
    }

    NWrappers::NExternalStorage::IExternalStorageOperator::TPtr GetStorageOperatorOverride(
        const NTiers::TExternalStorageId& /*storageId*/) const override {
        return std::make_shared<NWrappers::NExternalStorage::TFakeExternalStorageOperator>("tiering-test-01", "fakeSecret");
    }

    void DoOnTabletInitCompleted(const TColumnShard& shard) override {
        TController::DoOnTabletInitCompleted(shard);
        if (OnTabletInit) {
            OnTabletInit(shard);
        }
    }

    void OnAfterLocalTxCommitted(const NActors::TActorContext& ctx, const TColumnShard& shard, const TString& txInfo) override {
        TController::OnAfterLocalTxCommitted(ctx, shard, txInfo);
        if (txInfo == "start_preparation") {
            ++CommitPreparationsFinished;
        }
    }
};

const TInternalPathId TableWithoutPortions = TInternalPathId::FromRawValue(999);

TString EscapeMiniKQLString(TStringBuf value) {
    TStringStream escaped;
    NYql::EscapeArbitraryAtom(value, '"', &escaped);
    return escaped.Str();
}

const ui64 TableId = 1;
const ui64 LockId = 7;
const TDuration NoAnswerWait = TDuration::Seconds(1);

struct TShardOptions {
    ui32 TableCount = 1;
    bool InMemMetadata = false;
    TString CompactionPreset = "tiling++";
    TString TilingJson;
    bool DeferredLoading = true;
    bool DecimalKey = false;
    bool WithTtl = false;
};

TestTableDescription MakeTable(const TShardOptions& shardOptions) {
    TestTableDescription table;
    if (shardOptions.DecimalKey) {
        const NArrow::NTest::TTestColumn column("decimal", NScheme::TTypeInfo(NScheme::TDecimalType::Default()));
        table.Schema.push_back(column);
        table.Pk.push_back(column);
    }
    return table;
}

// Every table gets three committed portions, one per write: rows 0..99, 200..299, 400..499; batches of one portion each after a reboot,
// the newest first: after one batch the keys from 499 are loaded, after two from 299, after three everything
class TShardWithPortions {
    static constexpr ui64 PeerTabletId = TTestTxConfig::TxTablet0 + 1;

public:
    NKikimr::NYDBTest::TControllers::TGuard<TDefaultTestsController> Controller =
        NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
    TTestBasicRuntime Runtime;
    TActorId Sender;
    NOlap::TSnapshot Snapshot = NOlap::TSnapshot::Zero();
    ui64 TxId = 100;
    const TestTableDescription Table;

    explicit TShardWithPortions(const TShardOptions& shardOptions = {})
        : Table(MakeTable(shardOptions))
    {
        Controller->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        if (shardOptions.WithTtl) {
            Controller->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::TTL);
            Controller->SetOverrideTasksActualizationLag(TDuration::Zero());
            Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->SetSecretKey("fakeSecret");
        }
        TTester::Setup(Runtime);
        if (shardOptions.WithTtl) {
            Runtime.GetAppData().FeatureFlags.SetEnableTieringInColumnShard(true);
        }
        Runtime.GetAppData().ColumnShardConfig.SetDefaultCompactionPreset(shardOptions.CompactionPreset);
        Runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetEnabled(shardOptions.DeferredLoading);
        Runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetPortionsPerBatch(1);
        Sender = Runtime.AllocateEdgeActor();
        CreateTestBootstrapper(Runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        Runtime.DispatchEvents(options);
        CreateTables(shardOptions);
        for (ui32 i = 0; i < shardOptions.TableCount; ++i) {
            for (ui64 from = 0; from < 600; from += 200) {
                WriteAndCommit(TableId + i, { from, from + 100 });
            }
        }
    }

    void CreateTables(const TShardOptions& shardOptions) {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        auto* init = tx.MutableInitShard();
        init->SetOwnerPath("/Root/olap");
        init->SetOwnerPathId(TableId);
        for (ui32 i = 0; i < shardOptions.TableCount; ++i) {
            auto* table = init->AddTables();
            TSchemeShardLocalPathId::FromRawValue(TableId + i).ToProto(*table);
            TTestSchema::InitSchema(Table.Schema, Table.Pk, {}, table->MutableSchema());
            if (shardOptions.WithTtl) {
                TTestSchema::TTableSpecials specials;
                specials.Tiers.emplace_back(TTestSchema::TStorageTier("cold").SetTtlColumn("timestamp"));
                specials.Tiers.back().EvictAfter = TDuration::Zero();
                specials.Tiers.back().S3 = TTestSchema::TStorageTier::FakeS3();
                TTestSchema::InitTiersAndTtl(specials, table->MutableTtlSettings());
                Controller->OverrideTiers = TTestSchema::BuildSnapshot(specials);
                RefreshTiering(Runtime, Sender);
            }
            if (shardOptions.InMemMetadata) {
                table->MutableSchema()->MutableOptions()->MutableMetadataManagerConstructor()->SetClassName("in_mem");
            }
            if (shardOptions.TilingJson) {
                auto* planner = table->MutableSchema()->MutableOptions()->MutableCompactionPlannerConstructor();
                planner->SetClassName("tiling++");
                planner->MutableTiling()->SetJson(shardOptions.TilingJson);
            }
        }
        Y_UNUSED(SetupSchema(Runtime, Sender, tx.SerializeAsString(), 10));
    }

    void WriteAndCommit(const ui64 tableId, const std::pair<ui64, ui64> rows,
        const NEvWrite::EModificationType modificationType = NEvWrite::EModificationType::Upsert) {
        std::vector<ui64> writeIds;
        UNIT_ASSERT(
            WriteData(Runtime, Sender, TxId, tableId, MakeTestBlob(rows, Table.Schema), Table.Schema, true, &writeIds, modificationType));
        const TPlanStep planStep = ProposeCommit(Runtime, Sender, TxId, writeIds);
        PlanCommit(Runtime, Sender, planStep, TxId);
        Snapshot = NOlap::TSnapshot(planStep, Max<ui64>());
        ++TxId;
    }

    void Reboot() {
        RebootTablet(Runtime, TTestTxConfig::TxTablet0, Sender);
    }

    // Persist the local commit vote before reboot, but keep the portions uncommitted
    // until the peer replies. A simple commit would abort on the restored broken lock.
    TPlanStep StartDistributedCommit(const ui64 txId, const ui64 lockId = 1) {
        const auto* lock = Controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId);
        UNIT_ASSERT(lock);
        auto commit = std::make_unique<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        auto& locks = *commit->Record.MutableLocks();
        locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        locks.AddSendingShards(TTestTxConfig::TxTablet0);
        locks.AddSendingShards(PeerTabletId);
        locks.AddReceivingShards(TTestTxConfig::TxTablet0);
        locks.SetArbiterColumnShard(TTestTxConfig::TxTablet0);
        auto* protoLock = locks.AddLocks();
        protoLock->SetLockId(lockId);
        protoLock->SetGeneration(lock->GetGeneration());
        protoLock->SetCounter(lock->GetInternalGenerationCounter());
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, commit.release());
        const auto prepared = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        const TPlanStep planStep{ prepared->Get()->Record.GetMinStep() };

        auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(planStep.Val(), 0, TTestTxConfig::TxTablet0);
        auto* tx = plan->Record.AddTransactions();
        tx->SetTxId(txId);
        ActorIdToProto(Sender, tx->MutableAckTo());
        const auto preparationsBefore = Controller->CommitPreparationsFinished;
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, plan.release());
        // The operator changes in Execute; reboot only after Complete confirms that its vote is durable.
        Runtime.WaitFor("local commit vote saved, waiting for peer", [&] {
            return Controller->CommitPreparationsFinished > preparationsBefore;
        });
        const auto op = Controller->GetTheOnlyShard()->GetProgressTxController().GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(
            txId, ETxOperatorStatus::InProgress);
        const auto body = op->SerializeToProto();
        const auto& data = body.GetPrimaryTabletData();
        UNIT_ASSERT(data.HasTxBroken());
        UNIT_ASSERT(!data.GetTxBroken());
        UNIT_ASSERT_VALUES_EQUAL(data.WaitShardsBrokenFlagsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(data.GetWaitShardsBrokenFlags(0), PeerTabletId);
        return planStep;
    }

    void FinishDistributedCommit(const ui64 txId, const TPlanStep planStep) {
        NKikimrTx::TReadSetData readSet;
        readSet.SetDecision(NKikimrTx::TReadSetData::DECISION_COMMIT);
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new TEvTxProcessing::TEvReadSet(planStep.Val(), txId, PeerTabletId,
                                                                       TTestTxConfig::TxTablet0, PeerTabletId, readSet.SerializeAsString()));
        const auto result = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        Wakeup(Runtime, Sender, TTestTxConfig::TxTablet0);
    }

    // written into the running shard: with a modifier every normalizer runs and fixes the rows before the recount
    void WriteWrongEssentialStats() {
        const TString& storageId = NOlap::NBlobOperations::TGlobal::DefaultStorageId;
        EraseLocalDbTableRow(
            Runtime, TTestTxConfig::TxTablet0, "EssentialStats", EssentialStatsKey(Engine().GetTables().begin()->first, storageId));
        NKikimrTxColumnShard::TEssentialStats stats;
        stats.SetRows(5);
        UpdateLocalDbTableRow(Runtime, TTestTxConfig::TxTablet0, "EssentialStats", EssentialStatsKey(TableWithoutPortions, storageId),
            Sprintf("'('('Stats (String '%s)))", EscapeMiniKQLString(stats.SerializeAsString()).c_str()));
    }

    static TString EssentialStatsKey(const TInternalPathId pathId, const TString& storageId) {
        return Sprintf(
            "'('('PathId (Uint64 '%" PRIu64 ")) '('StorageId (String '%s)))", pathId.GetRawValue(), EscapeMiniKQLString(storageId).c_str());
    }

    void RebootWithBlockedCoordinator(TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult>& replies) {
        Reboot();
        Runtime.WaitFor("blocked coordinator reply", [&] {
            return !replies.empty();
        }, TDuration::Seconds(10));
    }

    void AllowBatches(const std::optional<ui32> limit) {
        Controller->SetPortionBatchesLimit(limit);
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new TEvPrivate::TEvPeriodicWakeup(true));
    }

    void WaitBatchesLoaded(const ui32 count) {
        Runtime.WaitFor("batches loaded", [&] {
            return Controller->GetPortionBatchesLoaded() >= count;
        }, TDuration::Seconds(30));
    }

    const NOlap::TColumnEngineForLogs& Engine() {
        return Controller->GetTheOnlyShard()->GetIndexAs<NOlap::TColumnEngineForLogs>();
    }

    NKikimrTableStats::TTableStats GetTableStats() {
        return GetTableStats(Engine().GetTables().begin()->first);
    }

    NKikimrTableStats::TTableStats GetTableStats(const TInternalPathId pathId) {
        NKikimrTableStats::TTableStats stats;
        Engine().GetDataStats()->FillTableEssentials(pathId, stats);
        return stats;
    }

    // what the rows must hold: the stats of the portions in memory
    NKikimrTableStats::TTableStats RecountTableStats() {
        const auto& granule = Engine().GetDataStats()->GetGranuleStats(Engine().GetTables().begin()->first);
        NKikimrTableStats::TTableStats stats;
        stats.SetRowCount(granule.GetWritten().GetRecordsCount() + granule.GetCompacted().GetRecordsCount());
        stats.SetDataSize(granule.GetAll().GetBlobBytes());
        stats.SetSmallBlobsVolumeBytes(granule.GetSmallBlobs().VolumeBytes);
        stats.SetSmallBlobsCount(granule.GetSmallBlobs().Count);
        return stats;
    }

    std::unique_ptr<TShardReader> StartScan(const std::pair<ui64, ui64> rows) {
        auto reader = std::make_unique<TShardReader>(Runtime, TTestTxConfig::TxTablet0, TableId, Snapshot);
        reader->SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader->AddRange(MakeTestRange(rows, true, true, Table.Pk));
        reader->StartScanner();
        return reader;
    }

    ui64 ReadRows(TShardReader& reader) {
        reader.Ack();
        const auto rows = reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        return rows ? rows->num_rows() : 0;
    }

    void StartWrite(const std::pair<ui64, ui64> rows, const NEvWrite::EModificationType modificationType = NEvWrite::EModificationType::Upsert,
        const ui64 lockId = 1) {
        UNIT_ASSERT(
            WriteData(Runtime, Sender, 2, TableId, MakeTestBlob(rows, Table.Schema), Table.Schema, false, nullptr, modificationType, lockId));
    }

    void StartWriteWithTimeout(const std::pair<ui64, ui64> rows, const ui64 lockId) {
        UNIT_ASSERT(WriteData(Runtime, Sender, TTestTxConfig::TxTablet0, 2, TableId, MakeTestBlob(rows, Table.Schema), Table.Schema, nullptr,
            NEvWrite::EModificationType::Upsert, lockId, TDuration::Seconds(1)));
    }

    void StartSnapshotIsolatedUpsert(const std::pair<ui64, ui64> rows) {
        auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(2, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        write->SetLockId(LockId, 1);
        write->Record.SetLockMode(NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
        write->Record.MutableMvccSnapshot()->SetStep(Snapshot.GetPlanStep());
        write->Record.MutableMvccSnapshot()->SetTxId(Snapshot.GetTxId());
        auto& operation = write->AddOperation(
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, TTableId(0, TableId, 1), {}, 0, NKikimrDataEvents::FORMAT_ARROW);
        *operation.MutablePayloadSchema() = NArrow::SerializeSchema(*NArrow::MakeArrowSchema(Table.Schema));
        NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> writer(*write);
        writer.AddDataToPayload(MakeTestBlob(rows, Table.Schema));
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, write.release());
    }

    bool IsWriteAnswered() {
        TAutoPtr<IEventHandle> handle;
        return Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle, NoAnswerWait);
    }

    ui32 WaitWriteStatus() {
        return WaitWriteResult(Runtime, TTestTxConfig::TxTablet0);
    }

    // the gate's own retry is a scheduled wakeup, which the test runtime drops
    void ExpireWaitingWrites() {
        Runtime.AdvanceCurrentTime(TDuration::Seconds(2));
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new TEvents::TEvWakeup(1));
    }

    ui64 GetSimpleCounter(const TString& name) {
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new TEvTablet::TEvGetCounters());
        const auto ev = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(Sender, TDuration::Seconds(10));
        UNIT_ASSERT_C(ev, "no counter response for " << name);
        for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (counter.GetName() == name) {
                return counter.GetValue();
            }
        }
        UNIT_FAIL("counter " << name << " not found");
        return 0;
    }

    void NotifyLockGone() {
        ForwardToTablet(
            Runtime, TTestTxConfig::TxTablet0, Sender, new NLongTxService::TEvLongTxService::TEvLockStatus(LockId, Runtime.GetNodeId(),
                                                           NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND));
    }

    const NColumnShard::TOperationsManager& Operations() {
        return Controller->GetTheOnlyShard()->GetOperationsManager();
    }

    void AddSchemaVersion(const ui32 version) {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, true, version, Table.Schema, Table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(version);
        Y_UNUSED(SetupSchema(Runtime, Sender, tx.SerializeAsString(), 200 + version));
    }

    void SendPeriodicWakeup() {
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new TEvPrivate::TEvPeriodicWakeup(true));
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardDeferredPortionLoading) {
    Y_UNIT_TEST(DeferredLoadRegistersOptimizedPortionsWithTiering) {
        Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->Clear();
        Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->ResetWriteCounters();
        TShardWithPortions shard({ .TilingJson = R"({"accumulator_portion_size_limit":1})", .WithTtl = true });
        shard.AllowBatches(0);
        shard.Reboot();
        shard.Controller->OptimizedEvictionChecks = 0;
        shard.Controller->UnoptimizedEvictionChecks = 0;

        shard.Controller->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::TTL);
        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->UnoptimizedEvictionChecks, 0);
        UNIT_ASSERT(shard.Controller->OptimizedEvictionChecks > 0);

        const auto allPortionsExported = [&] {
            const auto portions = shard.Engine().GetTables().begin()->second->GetActivePortions();
            if (portions.size() != 3) {
                return false;
            }
            for (const auto& portion : portions) {
                if (portion->GetTierNameDef(NOlap::NBlobOperations::TGlobal::DefaultStorageId) != "/cold") {
                    return false;
                }
            }
            return true;
        };
        for (ui32 i = 0; i < 30 && !allPortionsExported(); ++i) {
            shard.SendPeriodicWakeup();
            shard.Runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT(allPortionsExported());
        UNIT_ASSERT(Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() > 0);
    }

    Y_UNIT_TEST(LoadsEveryPortionWhileMediatorTimeIsUnavailable) {
        TShardWithPortions shard;
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);
        shard.WaitBatchesLoaded(3);
        UNIT_ASSERT(shard.Engine().AreAllPortionsLoaded(std::nullopt));
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().begin()->second->GetPortions().size(), 3);
    }

    // the newest portion comes first, so a scan of recent keys does not wait for the rest
    Y_UNIT_TEST(ScanOfNewestKeysPassesAfterFirstBatch) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        auto newest = shard.StartScan({ 499, 499 });
        UNIT_ASSERT(!newest->WaitScannerAnswer(NoAnswerWait));

        shard.AllowBatches(1);
        UNIT_ASSERT(newest->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*newest), 1);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetPortionBatchesLoaded(), 1);
    }

    Y_UNIT_TEST(ScanOfOldestKeysWaitsForLastBatch) {
        TShardWithPortions shard;
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);
        auto oldest = shard.StartScan({ 0, 10 });
        UNIT_ASSERT(!oldest->WaitScannerAnswer(NoAnswerWait));

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT(oldest->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*oldest), 11);
    }

    Y_UNIT_TEST(SnapshotlessScanReadsLatestAfterLoading) {
        TShardWithPortions shard;
        shard.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        shard.Controller->SetOverrideMaxReadStaleness(TDuration::Seconds(5));
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, NOlap::TSnapshot::Zero());
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.Runtime.WaitFor("scan waiting for portions", [&] {
            return shard.Controller->GetTheOnlyShard()->GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_LOADED_PORTIONS) == 1;
        }, TDuration::Seconds(10));

        shard.Runtime.AdvanceCurrentTime(TDuration::Seconds(10));
        shard.WriteAndCommit(TableId, { 500, 501 });
        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT(reader.WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT(!reader.IsError());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(reader), 301);
    }

    Y_UNIT_TEST(WriteOfOldestKeysWaitsForLastBatch) {
        TShardWithPortions shard;
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, 2, TableId, MakeTestBlob({ 50, 60 }, shard.Table.Schema), shard.Table.Schema, false,
            nullptr, NEvWrite::EModificationType::Upsert, 1));
        TAutoPtr<IEventHandle> handle;
        UNIT_ASSERT(!shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle, NoAnswerWait));

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(
            WaitWriteResult(shard.Runtime, TTestTxConfig::TxTablet0), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(RestartInTheMiddleLoadsEverything) {
        TShardWithPortions shard;
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);

        shard.Controller->SetPortionBatchesLimit(std::nullopt);
        shard.Reboot();
        shard.WaitBatchesLoaded(4);
        UNIT_ASSERT(shard.Engine().AreAllPortionsLoaded(std::nullopt));
        auto reader = shard.StartScan({ 0, 499 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 300);
    }

    // a prepared transaction's portion is loaded in TTxInit and met again in a batch
    Y_UNIT_TEST(UncommittedPortionLoadedAtStartIsNotLoadedTwice) {
        TShardWithPortions shard;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, shard.TxId, TableId, MakeTestBlob({ 1000, 1010 }, shard.Table.Schema), shard.Table.Schema, true));
        const ui64 txId = shard.TxId++;
        const TPlanStep planStep = shard.StartDistributedCommit(txId);

        shard.Reboot();
        shard.WaitBatchesLoaded(4);
        UNIT_ASSERT(shard.Engine().AreAllPortionsLoaded(std::nullopt));
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().begin()->second->GetInsertedPortions().size(), 1);

        shard.FinishDistributedCommit(txId, planStep);
        shard.Snapshot = NOlap::TSnapshot(planStep, Max<ui64>());
        auto reader = shard.StartScan({ 0, 1010 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 310);
    }

    // the fixture's three committed portions are small blobs too
    Y_UNIT_TEST(UncommittedPortionIsCountedFromWriteToCommit) {
        TShardWithPortions shard;
        const auto stats = [&]() -> const NColumnShard::TDataStatsByStorage& {
            return shard.Engine().GetTables().begin()->second->GetDataStats();
        };
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, shard.TxId, TableId, MakeTestBlob({ 1000, 1010 }, shard.Table.Schema), shard.Table.Schema, true));
        const ui64 txId = shard.TxId++;
        const TPlanStep planStep = shard.StartDistributedCommit(txId);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetUncommitted().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetSmallBlobs().Count, 4);

        shard.Reboot();
        shard.WaitBatchesLoaded(4);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetUncommitted().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetWritten().GetCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetSmallBlobs().Count, 4);

        shard.FinishDistributedCommit(txId, planStep);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetUncommitted().GetCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetWritten().GetCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(stats().GetSmallBlobs().Count, 4);
    }

    // a write without a transaction is committed in Execute, before its portion becomes inserted in Complete
    Y_UNIT_TEST(NoTxWritePortionIsCountedAsWritten) {
        TShardWithPortions shard;
        shard.StartWrite({ 1000, 1010 }, NEvWrite::EModificationType::Upsert, 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        const auto& stats = shard.Engine().GetTables().begin()->second->GetDataStats();
        UNIT_ASSERT(stats.GetUncommitted().IsEmpty());
        UNIT_ASSERT_VALUES_EQUAL(stats.GetWritten().GetCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetSmallBlobs().Count, 4);
    }

    Y_UNIT_TEST(TablesLoadInTurn) {
        TShardWithPortions shard({ .TableCount = 2 });
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().size(), 2);
        for (const auto& [_, granule] : shard.Engine().GetTables()) {
            UNIT_ASSERT_VALUES_EQUAL(granule->GetPortions().size(), 1);
        }

        shard.AllowBatches(5);
        shard.WaitBatchesLoaded(5);
        UNIT_ASSERT(!shard.Engine().AreAllPortionsLoaded(std::nullopt));

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(6);
        UNIT_ASSERT(shard.Engine().AreAllPortionsLoaded(std::nullopt));
        for (const auto& [_, granule] : shard.Engine().GetTables()) {
            UNIT_ASSERT_VALUES_EQUAL(granule->GetPortions().size(), 3);
        }
    }

    // the batches are held, so the scan answers only if TTxInit loaded every portion
    Y_UNIT_TEST(InMemMetadataLoadsEverythingAtStart) {
        TShardWithPortions shard({ .InMemMetadata = true });
        shard.AllowBatches(0);
        shard.Reboot();
        auto reader = shard.StartScan({ 0, 499 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 300);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetPortionBatchesLoaded(), 0);
    }

    Y_UNIT_TEST(DecimalKeyLoadsEverythingAtStart) {
        TShardWithPortions shard({ .DecimalKey = true });
        shard.AllowBatches(0);
        shard.Reboot();
        auto reader = shard.StartScan({ 0, 499 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 300);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetPortionBatchesLoaded(), 0);
    }

    // TTxInit counts the portions it loads, as the batches do
    Y_UNIT_TEST(FullLoadAtStartCountsPortions) {
        TShardWithPortions shard({ .DeferredLoading = false });
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/Index/InsertedPortions"), 3);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/Index/InsertedRows"), 300);
    }

    // every change updates the rows in its Execute, so the rows read at the start are what the portions hold
    Y_UNIT_TEST(EssentialStatsFollowEveryChange) {
        TShardWithPortions shard({ .TilingJson = R"({"accumulator_portion_size_limit":1,"last_level_candidate_portions_overload":10})" });
        shard.Runtime.GetAppData().FeatureFlags.SetEnableCompactionOverloadDetection(false);
        for (ui32 i = 0; i < 20; ++i) {
            shard.WriteAndCommit(TableId, { 600, 610 });
        }
        shard.StartWrite({ 2000, 2010 }, NEvWrite::EModificationType::Upsert, 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, shard.TxId++, TableId, MakeTestBlob({ 1000, 1010 }, shard.Table.Schema),
            shard.Table.Schema, true, &writeIds, NEvWrite::EModificationType::Upsert, LockId));
        shard.NotifyLockGone();
        shard.Runtime.WaitFor("lock aborted", [&] {
            return !shard.Operations().GetLockOptional(LockId);
        }, TDuration::Seconds(30));

        shard.Controller->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("compacted", [&] {
            return shard.Controller->GetCompactionFinishedCounter().Val() > 0;
        }, TDuration::Seconds(60));
        shard.Controller->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        shard.Controller->SetOverrideStalenessLivetimePing(TDuration::Zero());
        shard.Controller->SetOverrideUsedSnapshotLivetime(TDuration::Zero());
        // cleanup waits for the plan step to pass the read window, and commits move it
        for (ui32 i = 0; i < 60 && !shard.Controller->GetPortionsErasedCounter().Val(); ++i) {
            shard.Runtime.SimulateSleep(TDuration::Seconds(1));
            shard.WriteAndCommit(TableId, { 3000, 3010 });
            shard.SendPeriodicWakeup();
        }
        UNIT_ASSERT_GT(shard.Controller->GetPortionsErasedCounter().Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().ShortDebugString(), shard.RecountTableStats().ShortDebugString());

        shard.Controller->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Cleanup);
        shard.AllowBatches(0);
        shard.Reboot();
        const TString fromRows = shard.GetTableStats().ShortDebugString();
        shard.AllowBatches(std::nullopt);
        shard.Runtime.WaitFor("loaded", [&] {
            return shard.Engine().AreAllPortionsLoaded(std::nullopt);
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(shard.RecountTableStats().ShortDebugString(), fromRows);
    }

    Y_UNIT_TEST(ShardCountersWaitForEveryPortion) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/Index/InsertedRows"), 0);

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/Index/InsertedRows"), 300);
    }

    Y_UNIT_TEST(FullLoadRecalculatesWrongEssentialStats) {
        TShardWithPortions shard({ .DeferredLoading = false });
        shard.WriteWrongEssentialStats();
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 300);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats(TableWithoutPortions).GetRowCount(), 0);
    }

    // a write while loading reaches the rows and the group stats in the same Execute, so the recalculation keeps it
    Y_UNIT_TEST(AllLoadedRecalculatesWrongEssentialStats) {
        TShardWithPortions shard;
        shard.WriteWrongEssentialStats();
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.WriteAndCommit(TableId, { 1000, 1010 });
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 10);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats(TableWithoutPortions).GetRowCount(), 5);

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        auto* executor = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::IExecutor*>(
            shard.Runtime.FindActor(shard.Controller->GetTheOnlyShard()->ExecutorID()));
        UNIT_ASSERT(executor && executor->GetResourceMetrics());
        const ui64 expectedBytes = shard.RecountTableStats().GetDataSize();
        shard.Runtime.WaitFor("recounted storage size published", [&] {
            return executor->GetResourceMetrics()->StorageUser.GetValue() == expectedBytes;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 310);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats(TableWithoutPortions).GetRowCount(), 0);
    }

    // the rows keep the small blobs of the old threshold until the recount at ALL_LOADED
    Y_UNIT_TEST(AllLoadedRecalculatesSmallBlobsAfterThresholdChange) {
        TShardWithPortions shard;
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetSmallBlobsCount(), 3);
        shard.Runtime.GetAppData().SmallBlobsQuotaConfig.SetSmallBlobSizeThresholdBytes(1);
        shard.AllowBatches(0);
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetSmallBlobsCount(), 3);

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        shard.Runtime.WaitFor("essentials recalculated", [&] {
            return shard.GetTableStats().GetSmallBlobsCount() == 0;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 300);
    }

    Y_UNIT_TEST(ScanWaitingForLoadedPortionsIsCounted) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        auto reader = shard.StartScan({ 100, 200 });
        UNIT_ASSERT(!reader->WaitScannerAnswer(NoAnswerWait));
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/ScansWaitingLoadedPortions"), 1);

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/ScansWaitingLoadedPortions"), 0);
    }

    Y_UNIT_TEST(ScanAtLastPlannedStepRunsDuringCatchUp) {
        TShardWithPortions shard({ .DeferredLoading = false });
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);

        auto reader = shard.StartScan({ 0, 99 });
        UNIT_ASSERT(reader->WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 100);
    }

    Y_UNIT_TEST(FutureScanRequestsPlanStepAfterCatchUp) {
        TShardWithPortions shard({ .DeferredLoading = false });
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);
        const ui64 step = shard.Snapshot.GetPlanStep() + 1000000;
        TBlockEvents<TEvMediatorTimecast::TEvWaitPlanStep> waits(shard.Runtime);
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.AddRange(MakeTestRange({ 100, 200 }, true, true, shard.Table.Pk));
        reader.StartScanner();
        UNIT_ASSERT(!reader.WaitScannerAnswer(NoAnswerWait));
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/ScansWaitingSnapshot"), 1);
        UNIT_ASSERT(waits.empty());
        coordinatorReplies.Unblock();
        shard.Runtime.WaitFor("scan plan step request", [&] {
            return !waits.empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(waits.front()->Get()->PlanStep, step);
    }

    Y_UNIT_TEST(WriteWaitsForMediatorTime) {
        TShardWithPortions shard({ .DeferredLoading = false });
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);

        shard.StartWrite({ 600, 610 }, NEvWrite::EModificationType::Upsert, /*lockId=*/0);
        const auto queuedWrites = GetServiceCounters(shard.Runtime.GetAppData().Counters, "tablets")
                                      ->GetSubgroup("subsystem", "columnshard")
                                      ->GetSubgroup("module_id", "CS")
                                      ->GetSubgroup("activity", "writing")
                                      ->FindCounter("Value/Write/Queue/Size");
        UNIT_ASSERT(queuedWrites);
        shard.Runtime.WaitFor("write queued during catch-up", [&] {
            return queuedWrites->Val() == 1;
        }, TDuration::Seconds(10));

        coordinatorReplies.Unblock();
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(WriteTimesOutDuringMediatorCatchUp) {
        TShardWithPortions shard({ .DeferredLoading = false });
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);
        shard.Runtime.EnableScheduleForActor(coordinatorReplies.front()->GetRecipientRewrite());

        const auto sentAt = shard.Runtime.GetCurrentTime();
        shard.StartWriteWithTimeout({ 600, 610 }, 0);
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        UNIT_ASSERT_GE(shard.Runtime.GetCurrentTime() - sentAt, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesInFly"), 0);
    }

    Y_UNIT_TEST(LockRangeMemoryLimitAbortsQueuedWriteOnAnotherTable) {
        TShardWithPortions shard({ .TableCount = 2, .DeferredLoading = false });
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinatorReplies(shard.Runtime);
        shard.RebootWithBlockedCoordinator(coordinatorReplies);

        shard.StartWrite({ 600, 610 }, NEvWrite::EModificationType::Upsert, LockId);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesInFly"), 1);
        UNIT_ASSERT(!shard.Operations().GetLockOptional(LockId));

        const auto ranges =
            NOlap::TPKRangesFilter::BuildFromRecordBatchLines(MakeTestBatch<arrow::UInt64Type>({ "key" }, std::vector<ui64>{ 1 }));
        shard.Runtime.GetAppData().ColumnShardConfig.SetInFlightLocksRangesBytesLimit(ranges->GetMemorySize() - 1);
        auto secondWriter = shard.Runtime.AllocateEdgeActor();
        UNIT_ASSERT(WriteData(shard.Runtime, secondWriter, 3, TableId + 1, MakeTestBlob({ 600, 610 }, shard.Table.Schema), shard.Table.Schema,
            false, nullptr, NEvWrite::EModificationType::Upsert, LockId));

        for (const auto& writer : { secondWriter, shard.Sender }) {
            const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(writer, TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }
    }

    // an insert reads the rows it writes through an internal scan
    Y_UNIT_TEST(InsertBelowLoadedKeysWaits) {
        TShardWithPortions shard;
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.StartWrite({ 300, 310 }, NEvWrite::EModificationType::Insert);
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(WriteAboveLoadedKeysLands) {
        TShardWithPortions shard;
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.StartWrite({ 600, 610 });
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(LcBucketsWriteBelowLoadedKeysLands) {
        TShardWithPortions shard({ .CompactionPreset = "lc-buckets" });
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.StartWrite({ 100, 110 });
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    // its own read needs the rows, so it waits at the write gate, where it has a timeout
    Y_UNIT_TEST(LcBucketsInsertBelowLoadedKeysWaits) {
        TShardWithPortions shard({ .CompactionPreset = "lc-buckets" });
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.StartWrite({ 300, 310 }, NEvWrite::EModificationType::Insert);
        UNIT_ASSERT(!shard.IsWriteAnswered());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesWaitingLoadedPortions"), 1);

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    // a blind write under snapshot isolation reads the rows committed after its snapshot to find conflicts
    Y_UNIT_TEST(LcBucketsSnapshotIsolatedUpsertBelowLoadedKeysWaits) {
        TShardWithPortions shard({ .CompactionPreset = "lc-buckets" });
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.StartSnapshotIsolatedUpsert({ 300, 310 });
        UNIT_ASSERT(!shard.IsWriteAnswered());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesWaitingLoadedPortions"), 1);

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    // overlapping portions in the last level overload tiling++; compaction must clear it with the loading held
    Y_UNIT_TEST(CompactionClearsWriteOverloadWhileLoading) {
        TShardWithPortions shard({ .TilingJson = R"({"accumulator_portion_size_limit":1,"last_level_candidate_portions_overload":10})" });
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        shard.Runtime.GetAppData().FeatureFlags.SetEnableCompactionOverloadDetection(false);
        for (ui32 i = 0; i < 20; ++i) {
            shard.WriteAndCommit(TableId, { 600, 610 });
        }
        shard.Runtime.GetAppData().FeatureFlags.SetEnableCompactionOverloadDetection(true);
        shard.Runtime.EnableScheduleForActor(shard.Controller->GetTheOnlyShard()->SelfId());
        shard.StartWrite({ 700, 710 });
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.Controller->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("compaction overload cleared", [&] {
            return !shard.Engine().GetTables().begin()->second->GetOptimizerPlanner().GetUsefulMetric().IsCritical();
        }, TDuration::Seconds(60));
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetPortionBatchesLoaded(), 1);
    }

    Y_UNIT_TEST(CompactionSkipsDeletesOutsideTheLoadedRange) {
        TShardWithPortions shard;
        shard.WriteAndCommit(TableId, { 50, 450 }, NEvWrite::EModificationType::Delete);
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);

        const auto granule = shard.Engine().GetTables().begin()->second;
        const auto& portions = granule->GetPortions();
        UNIT_ASSERT_VALUES_EQUAL(portions.size(), 2);
        const auto it = std::find_if(portions.begin(), portions.end(), [](const auto& entry) {
            return entry.second->GetMeta().GetDeletionsCount() != 0;
        });
        UNIT_ASSERT(it != portions.end());
        const auto wideDelete = it->second;
        UNIT_ASSERT(!granule->GetNextOptimizationTask(granule, shard.Controller->GetTheOnlyShard()->GetDataLocksManager()));

        // With loading held at 449, only the 400..499 upsert and the 470..479 delete can compact.
        shard.WriteAndCommit(TableId, { 470, 480 }, NEvWrite::EModificationType::Delete);
        shard.Controller->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("covered delete compacted", [&] {
            return shard.Controller->GetCompactionFinishedCounter().Val() > 0;
        }, TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetPortionBatchesLoaded(), 2);
        UNIT_ASSERT(!wideDelete->HasRemoveSnapshot());

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(4);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("wide delete compacted", [&] {
            return wideDelete->HasRemoveSnapshot();
        }, TDuration::Seconds(60));

        // Read at a snapshot after compaction.
        shard.WriteAndCommit(TableId, { 600, 601 });
        auto reader = shard.StartScan({ 0, 499 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 90);
    }

    Y_UNIT_TEST(DeleteCommittedDuringLoadingStaysLockedUntilItsKeyIsLoaded) {
        using NOlap::NDataLocks::ELockCategory;
        NOlap::TPortionInfo::TConstPtr deletePortion;
        TShardWithPortions shard;
        const ui64 txId = shard.TxId++;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, txId, TableId, MakeTestBlob({ 400, 401 }, shard.Table.Schema), shard.Table.Schema,
            true, nullptr, NEvWrite::EModificationType::Delete));
        const auto step = shard.StartDistributedCommit(txId);

        shard.Controller->OnTabletInit = [&](const TColumnShard& rebootedShard) {
            const auto& inserted = rebootedShard.GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables().begin()->second->GetInsertedPortions();
            UNIT_ASSERT_VALUES_EQUAL(inserted.size(), 1);
            deletePortion = inserted.begin()->second;
            UNIT_ASSERT(rebootedShard.GetDataLocksManager()->IsLocked(*deletePortion, ELockCategory::Compaction));
        };
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        UNIT_ASSERT_C(deletePortion, "tablet initialization must check the recovered delete");
        const auto granule = shard.Engine().GetTables().begin()->second;
        shard.FinishDistributedCommit(txId, step);

        const auto& locks = shard.Controller->GetTheOnlyShard()->GetDataLocksManager();
        UNIT_ASSERT(locks->IsLocked(*deletePortion, ELockCategory::Compaction));
        UNIT_ASSERT(!locks->IsLocked(*deletePortion, ELockCategory::Actualization));
        UNIT_ASSERT(!locks->IsLocked(*granule, ELockCategory::Compaction));

        // Batch two reaches key 400 with the same delete that is already in memory.
        shard.AllowBatches(2);
        shard.WaitBatchesLoaded(2);
        UNIT_ASSERT(!granule->GetLoadedKeyRanges().CoversAll());
        UNIT_ASSERT(!locks->IsLocked(*deletePortion, ELockCategory::Compaction));
    }

    Y_UNIT_TEST(WriteWaitingForLoadedPortionsIsCounted) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWrite({ 100, 110 });
        UNIT_ASSERT(!shard.IsWriteAnswered());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesWaitingLoadedPortions"), 1);

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesWaitingLoadedPortions"), 0);
    }

    // a held write still counts against the overload limit of the shard
    Y_UNIT_TEST(WriteWaitingForLoadedPortionsStaysInFlight) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWrite({ 100, 110 });
        UNIT_ASSERT(!shard.IsWriteAnswered());
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesInFly"), 1);

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetSimpleCounter("ColumnShard/WritesInFly"), 0);
    }

    Y_UNIT_TEST(WriteWaitingForLoadedPortionsTimesOutOverloaded) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWriteWithTimeout({ 100, 110 }, 1);
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.ExpireWaitingWrites();
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
    }

    Y_UNIT_TEST(TimedOutNoTxWriteLeavesNoLock) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWriteWithTimeout({ 100, 110 }, 0);
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.ExpireWaitingWrites();
        Y_UNUSED(shard.WaitWriteStatus());
        shard.Runtime.WaitFor("no lock of a not proposed transaction", [&] {
            return shard.Operations().GetLockIdsOfNotProposedTransactions().empty();
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(WriteWaitingForLoadedPortionsFailsWhenLockAborted) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWrite({ 100, 110 }, NEvWrite::EModificationType::Upsert, LockId);
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.NotifyLockGone();
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(LockOfWriteWaitingForLoadedPortionsIsAborted) {
        TShardWithPortions shard;
        shard.AllowBatches(0);
        shard.Reboot();
        shard.StartWrite({ 100, 110 }, NEvWrite::EModificationType::Upsert, LockId);
        UNIT_ASSERT(!shard.IsWriteAnswered());

        shard.NotifyLockGone();
        shard.Runtime.WaitFor("lock removed", [&] {
            return !shard.Operations().GetLockOptional(LockId);
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(WriteOfLockAbortedWhileParsedFails) {
        TShardWithPortions shard;
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);

        TBlockEvents<NOlap::TEvPassWriteGate> parsed(shard.Runtime);
        shard.StartWrite({ 600, 610 }, NEvWrite::EModificationType::Upsert, LockId);
        shard.Runtime.WaitFor("batch parsed", [&] {
            return !parsed.empty();
        }, TDuration::Seconds(30));

        shard.NotifyLockGone();
        shard.Runtime.WaitFor("lock marked for abort", [&] {
            const auto* lock = shard.Operations().GetLockOptional(LockId);
            return lock && lock->NeedsAborting();
        }, TDuration::Seconds(30));
        parsed.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(shard.WaitWriteStatus(), (ui32)NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(SysViewScanWaitsUntilEverythingIsLoaded) {
        TShardWithPortions shard;
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, shard.Snapshot);
        reader.SetTablePath("/.sys/primary_index_portion_stats");
        reader.SetReplyColumnIds({ NKikimr::NSysView::Schema::PrimaryIndexPortionStats::PortionId::ColumnId });
        reader.StartScanner();
        UNIT_ASSERT(!reader.WaitScannerAnswer(NoAnswerWait));

        shard.AllowBatches(std::nullopt);
        UNIT_ASSERT(reader.WaitScannerAnswer());
        Y_UNUSED(shard.ReadRows(reader));
    }

    // an unloaded portion may still use a version that no loaded portion uses
    Y_UNIT_TEST(SchemaCleanupWaitsUntilEverythingIsLoaded) {
        TShardWithPortions shard;
        shard.Runtime.GetAppData().FeatureFlags.SetEnableCSSchemasCollapsing(true);
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);

        shard.AddSchemaVersion(2);
        shard.AddSchemaVersion(3);
        shard.SendPeriodicWakeup();
        shard.Runtime.SimulateSleep(NoAnswerWait);
        UNIT_ASSERT_VALUES_EQUAL(shard.Controller->GetCleanupSchemasFinishedCounter().Val(), 0);

        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("schemas cleaned", [&] {
            return shard.Controller->GetCleanupSchemasFinishedCounter().Val() > 0;
        }, TDuration::Seconds(30));
    }
}

}   // namespace NKikimr
