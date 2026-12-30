#pragma once

#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>

namespace NKikimr::NTxUT::NPortionTests {

inline constexpr ui64 TableId = 1;

struct TShardOptions {
    ui32 TableCount = 1;
    bool InMemMetadata = false;
    TString CompactionPreset = "tiling++";
    TString TilingJson;
    bool DeferredLoading = true;
    bool DecimalKey = false;
    bool StartEmpty = false;
};

inline NColumnShard::TestTableDescription MakeTable(const TShardOptions& shardOptions) {
    NColumnShard::TestTableDescription table;
    if (shardOptions.DecimalKey) {
        const NArrow::NTest::TTestColumn column("decimal", NScheme::TTypeInfo(NScheme::TDecimalType::Default()));
        table.Schema.push_back(column);
        table.Pk.push_back(column);
    }
    return table;
}

// By default each table starts with rows 0..99, 200..299 and 400..499 in separate portions, loaded newest first after reboot.
template <class TController = NYDBTest::NColumnShard::TController>
class TShardWithPortionsBase {
public:
    NYDBTest::TControllers::TGuard<TController> Controller = NYDBTest::TControllers::RegisterCSControllerGuard<TController>();
    TTestBasicRuntime Runtime;
    TActorId Sender;
    NOlap::TSnapshot Snapshot = NOlap::TSnapshot::Zero();
    ui64 TxId = 100;
    const NColumnShard::TestTableDescription Table;

    explicit TShardWithPortionsBase(const TShardOptions& shardOptions = {})
        : Table(MakeTable(shardOptions))
    {
        Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        TTester::Setup(Runtime);
        Runtime.GetAppData().ColumnShardConfig.SetDefaultCompactionPreset(shardOptions.CompactionPreset);
        Runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetEnabled(shardOptions.DeferredLoading);
        Runtime.GetAppData().ColumnShardConfig.MutableDeferredPortionLoadingSettings()->SetPortionsPerBatch(1);
        Sender = Runtime.AllocateEdgeActor();
        CreateTestBootstrapper(Runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        Runtime.DispatchEvents(options);
        CreateTables(shardOptions);
        if (shardOptions.StartEmpty) {
            return;
        }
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
            NColumnShard::TSchemeShardLocalPathId::FromRawValue(TableId + i).ToProto(*table);
            TTestSchema::InitSchema(Table.Schema, Table.Pk, {}, table->MutableSchema());
            if (shardOptions.InMemMetadata) {
                table->MutableSchema()->MutableOptions()->MutableMetadataManagerConstructor()->SetClassName("in_mem");
            }
            if (shardOptions.TilingJson) {
                auto* planner = table->MutableSchema()->MutableOptions()->MutableCompactionPlannerConstructor();
                planner->SetClassName("tiling++");
                planner->MutableTiling()->SetJson(shardOptions.TilingJson);
            }
        }
        Y_UNUSED(NColumnShard::SetupSchema(Runtime, Sender, tx.SerializeAsString(), 10));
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

    void AllowBatches(const std::optional<ui32> limit) {
        Controller->SetPortionBatchesLimit(limit);
        SendPeriodicWakeup();
    }

    void WaitBatchesLoaded(const ui32 count) {
        Runtime.WaitFor("batches loaded", [&] {
            return Controller->GetPortionBatchesLoaded() >= count;
        }, TDuration::Seconds(30));
    }

    const NOlap::TColumnEngineForLogs& Engine() {
        return Controller->GetTheOnlyShard()->template GetIndexAs<NOlap::TColumnEngineForLogs>();
    }

    NKikimrTableStats::TTableStats GetTableStats() {
        return GetTableStats(Engine().GetTables().begin()->first);
    }

    NKikimrTableStats::TTableStats GetTableStats(const NColumnShard::TInternalPathId pathId) {
        NKikimrTableStats::TTableStats stats;
        Engine().GetDataStats()->FillTableEssentials(pathId, stats);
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

    void SendPeriodicWakeup() {
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, new NColumnShard::TEvPrivate::TEvPeriodicWakeup(true));
    }
};

}   // namespace NKikimr::NTxUT::NPortionTests
