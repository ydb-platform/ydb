#include <ydb/core/kqp/ut/olap/combinatory/variator.h>
#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/typed_local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/kqp_write_actor_settings.h>
#include <ydb/core/tx/columnshard/engines/predicate/filter.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/wrappers/fake_storage.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/builder.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/random/fast.h>
#include <util/system/mem_info.h>
#include <util/system/rusage.h>

#include <atomic>
#include <limits>
#include <thread>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpOlapWrite) {
    Y_UNIT_TEST(WriteFails) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NOlap::TWaitCompactionController>();
        csController->SetSmallSizeDetector(1000000);
        csController->SetIndexWriteControllerEnabled(false);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideBlobPutResultOnWriteValue(NKikimrProto::EReplyStatus::BLOCKED);
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->ResetWriteCounters();

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableWritePortionsOnInsert(true);
        TLocalHelper(kikimr).CreateTestOlapTable();
        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();
        {
            auto batch = TLocalHelper(kikimr).TestArrowBatch(30000, 1000000, 11000);
            TLocalHelper(kikimr).SendDataViaActorSystem("/Root/olapStore/olapTable", batch, Ydb::StatusIds::INTERNAL_ERROR);
        }
    }

    Y_UNIT_TEST(TierDraftsGC) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NOlap::TWaitCompactionController>();
        csController->SetSmallSizeDetector(1000000);
        csController->SetIndexWriteControllerEnabled(false);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->ResetWriteCounters();

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();

        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();
        auto tableClient = kikimr.GetTableClient();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);
        while (csController->GetCompactionStartedCounter().Val() == 0) {
            Cout << "Wait compaction..." << Endl;
            Sleep(TDuration::Seconds(2));
        }
        while (!Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount() ||
               !csController->GetIndexWriteControllerBrokeCount().Val()) {
            Cout << "Wait errors on write... " << Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount() << "/"
                 << csController->GetIndexWriteControllerBrokeCount().Val() << Endl;
            Sleep(TDuration::Seconds(2));
        }
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        const auto startInstant = TMonotonic::Now();
        while (Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() &&
               TMonotonic::Now() - startInstant < TDuration::Seconds(200)) {
            Cerr << "Waiting empty... " << Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() << Endl;
            Sleep(TDuration::Seconds(2));
        }

        YDB_LOG_VERIFY(!Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());
    }

    Y_UNIT_TEST(TestRemoveTableBeforeIndexation) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TController>();
        csController->SetIndexWriteControllerEnabled(false);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable();
        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();
        auto tableClient = kikimr.GetTableClient();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);
        TTypedLocalHelper("Utf8", kikimr).ExecuteSchemeQuery("DROP TABLE `/Root/olapStore/olapTable`;");
        csController->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->WaitCompactions(TDuration::Seconds(5));
    }

    TString scriptSimplificationWithWrite = R"(
        STOP_SCHEMAS_CLEANUP
        ------
        FAST_PORTIONS_CLEANUP
        ------
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1$$);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`
                {"levels" : [{"class_name" : "Zero", "expected_blobs_size" : 20, "portions_live_duration" : "1s", "portions_size_limit" : 40000000, "portions_count_available" : 1},
                             {"class_name" : "Zero", "expected_blobs_size" : 4000000}]}`)
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1) VALUES (1u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col2 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2) VALUES (2u, 2u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col3 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3) VALUES (3u, 3u, 3u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col4 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3, Col4) VALUES (4u, 4u, 4u, 4u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col5 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col3, Col4, Col5) VALUES (5u, 5u, 5u, 5u, 5u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` DROP COLUMN Col3
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col4, Col5) VALUES (6u, 6u, 6u, 6u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col7 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col4, Col5, Col7) VALUES (7u, 7u, 7u, 7u, 7u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col8 Uint32
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col2, Col4, Col5, Col7, Col8) VALUES (8u, 8u, 8u, 8u, 8u, 8u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` DROP COLUMN Col2
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (Col1, Col4, Col5, Col7, Col8) VALUES (9u, 9u, 9u, 9u, 9u)
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col9 Uint32
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: true
        ------
        RESTART_TABLETS
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: false
        ------
        READ: SELECT Col1, Col4, Col5, Col7, Col8 FROM `/Root/ColumnTable` ORDER BY Col1;
        EXPECTED: [[1u;#;#;#;#];[2u;#;#;#;#];[3u;#;#;#;#];[4u;[4u];#;#;#];[5u;[5u];[5u];#;#];[6u;[6u];[6u];#;#];[7u;[7u];[7u];[7u];#];[8u;[8u];[8u];[8u];[8u]];[9u;[9u];[9u];[9u];[9u]]]
        ------
        READ: SELECT SchemaVersion FROM `/Root/ColumnTable/.sys/primary_index_schema_stats` WHERE PresetId = 0 ORDER BY SchemaVersion;
        EXPECTED: [[[6u]];[[9u]];[[11u]]]
        ------
        STOP_PORTIONS_CLEANUP
        ------
        DATA:
        DELETE FROM `/Root/ColumnTable`
        ------
        ONE_COMPACTION:
        ------
        ONE_PORTIONS_CLEANUP
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: true
        ------
        RESTART_TABLETS
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: false
    )";
    Y_UNIT_TEST_STRING_VARIATOR(SimplificationWithWrite, scriptSimplificationWithWrite) {
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCSSchemasCollapsing(true);
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute(settings);
    }

    TString scriptSimplificationEmptyTable = R"(
        STOP_SCHEMAS_CLEANUP
        ------
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            Col1 Uint64 NOT NULL,
            PRIMARY KEY (Col1)
        )
        PARTITION BY HASH(Col1)
        WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = $$1$$);
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col2 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col3 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col4 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col5 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` DROP COLUMN Col3
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col7 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col8 Uint32
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` DROP COLUMN Col2
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTable` ADD COLUMN Col9 Uint32
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: true
        ------
        RESTART_TABLETS
        ------
        ONE_SCHEMAS_CLEANUP:
        EXPECTED: false
    )";
    Y_UNIT_TEST_STRING_VARIATOR(SimplificationEmptyTable, scriptSimplificationEmptyTable) {
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCSSchemasCollapsing(true);
        Variator::ToExecutor(Variator::SingleScript(__SCRIPT_CONTENT)).Execute(settings);
    }

    Y_UNIT_TEST(TierDraftsGCWithRestart) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NOlap::TWaitCompactionController>();
        csController->SetSmallSizeDetector(1000000);
        csController->SetIndexWriteControllerEnabled(false);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(100));
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::GC);
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->ResetWriteCounters();

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();
        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();
        auto tableClient = kikimr.GetTableClient();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);

        while (csController->GetCompactionStartedCounter().Val() == 0) {
            Cout << "Wait compaction..." << Endl;
            Sleep(TDuration::Seconds(2));
        }
        while (Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount() < 20 ||
               !csController->GetIndexWriteControllerBrokeCount().Val()) {
            Cout << "Wait errors on write... " << Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount() << "/"
                 << csController->GetIndexWriteControllerBrokeCount().Val() << Endl;
            Sleep(TDuration::Seconds(2));
        }
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);
        csController->WaitCompactions(TDuration::Seconds(5));
        YDB_LOG_VERIFY(Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());
        {
            const auto startInstant = TMonotonic::Now();
            YDB_LOG_VERIFY(Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount() == 0,
                {"count", Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount()});
            while (Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() &&
                   TMonotonic::Now() - startInstant < TDuration::Seconds(200)) {
                for (auto&& i : csController->GetShardActualIds()) {
                    kikimr.GetTestServer().GetRuntime()->Send(MakePipePerNodeCacheID(false), NActors::TActorId(),
                        new TEvPipeCache::TEvForward(new TEvents::TEvPoisonPill(), i, false));
                }
                csController->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::GC);
                Cerr << "Waiting empty... " << Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() << Endl;
                Sleep(TDuration::Seconds(2));
            }
        }

        YDB_LOG_VERIFY(!Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());
        const auto writesCountStart = Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount();
        const auto deletesCountStart = Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount();
        {
            const auto startInstant = TMonotonic::Now();
            while (TMonotonic::Now() - startInstant < TDuration::Seconds(10)) {
                for (auto&& i : csController->GetShardActualIds()) {
                    kikimr.GetTestServer().GetRuntime()->Send(MakePipePerNodeCacheID(false), NActors::TActorId(),
                        new TEvPipeCache::TEvForward(new TEvents::TEvPoisonPill(), i, false));
                }
                Cerr << "Waiting empty... " << Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount() << "/"
                     << Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount() << Endl;
                Sleep(TDuration::MilliSeconds(500));
            }
        }
        YDB_LOG_VERIFY(writesCountStart == Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount(),
            {"writes", writesCountStart},
            {"count", Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetWritesCount()});
        YDB_LOG_VERIFY(deletesCountStart == Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount(),
            {"deletes", deletesCountStart},
            {"count", Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->GetDeletesCount()});
    }

    Y_UNIT_TEST(DefaultValues) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        TTypedLocalHelper helper("Utf8", kikimr);
        helper.CreateTestOlapTable();
        helper.ExecuteSchemeQuery(
            "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=ALTER_COLUMN, NAME=field, "
            "`DEFAULT_VALUE`=`abcde`);");
        helper.FillPKOnly(0, 800000);

        auto selectQuery = TString(R"(
                SELECT
                    count(*) as count,
                FROM `/Root/olapStore/olapTable`
                WHERE field = 'abcde'
            )");

        auto tableClient = kikimr.GetTableClient();
        auto rows = ExecuteScanQuery(tableClient, selectQuery);
        UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 800000);
    }

    Y_UNIT_TEST(MultiWriteInTime) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableColumnShardConfig()->SetWritingBufferDurationMs(15000);
        settings.AppConfig.MutableColumnShardConfig()->SetWritingBufferVolumeBytes(32_MB);
        settings.AppConfig.MutableColumnShardConfig()->SetOnlyBulkUpsertWritingBuffer(false);
        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TReadOnlyController>();
        TTypedLocalHelper helper("Utf8", kikimr);
        helper.CreateTestOlapTable();

        auto writeSession = helper.StartWriting("/Root/olapStore/olapTable");
        writeSession.FillTable("field", NArrow::NConstruction::TStringPoolFiller(1, 1, "aaa", 1), 0, 800000);
        Sleep(TDuration::Seconds(1));
        writeSession.FillTable("field", NArrow::NConstruction::TStringPoolFiller(1, 1, "bbb", 1), 0.5, 800000);
        Sleep(TDuration::Seconds(1));
        writeSession.FillTable("field", NArrow::NConstruction::TStringPoolFiller(1, 1, "ccc", 1), 0.75, 800000);
        Sleep(TDuration::Seconds(1));
        writeSession.Finalize();
        {
            auto selectQuery = TString(R"(
                SELECT
                    field, count(*) as count,
                FROM `/Root/olapStore/olapTable`
                GROUP BY field
                ORDER BY field
            )");

            auto tableClient = kikimr.GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 400000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("field")), "aaa");
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("count")), 200000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[1].at("field")), "bbb");
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("count")), 800000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[2].at("field")), "ccc");
        }
        {
            auto selectQuery = TString(R"(
                SELECT COUNT(*) as count, MAX(PortionId) as portion_id, TabletId
                FROM `/Root/olapStore/olapTable/.sys/primary_index_portion_stats`
                GROUP BY TabletId
            )");

            auto tableClient = kikimr.GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("portion_id")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("portion_id")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("portion_id")), 1);
        }
        YDB_LOG_VERIFY(csController->GetCompactionStartedCounter().Val() == 0);
    }

    Y_UNIT_TEST(ColumnShardMaxOperationBytes) {
        auto checkConfigRange = [&](TKikimrRunner& kikimr) {
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            const auto edgeActor = runtime.AllocateEdgeActor();
            for (const auto& [configuredBytes, expectedBytes] : std::initializer_list<std::pair<ui64, ui64>>{
                    {0, 64_MB},
                    {64_KB, 64_MB},
                    {64_MB, 64_MB},
                    {64_GB, 64_MB},
                    {std::numeric_limits<ui64>::max(), 64_MB}})
            {
                auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                request->Record.MutableConfig()->MutableTableServiceConfig()
                    ->MutableWriteActorSettings()->SetColumnShardMaxOperationBytes(configuredBytes);
                runtime.Send(MakeKqpNodeServiceID(runtime.GetNodeId()), edgeActor, request.Release());
                auto response = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(
                    edgeActor, TDuration::Seconds(10));
                UNIT_ASSERT(response);
                UNIT_ASSERT_VALUES_EQUAL(GetWriteActorSettings().ColumnShardMaxOperationBytes, expectedBytes);
            }
        };

        auto countPortionsWithOperationSizeLimit = [&](const size_t limit) -> size_t {
            auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TController>();
            csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

            auto settings = TKikimrSettings().SetWithSampleTables(false);
            auto* tableServiceConfig = settings.AppConfig.MutableTableServiceConfig();
            tableServiceConfig->SetEnableOlapSink(true);
            tableServiceConfig->MutableWriteActorSettings()->SetColumnShardMaxOperationBytes(limit);

            TKikimrRunner kikimr(settings);
            TTypedLocalHelper helper("Utf8", kikimr);
            helper.CreateTestOlapTable(1, 1);

            auto result = kikimr.GetQueryClient()
                .ExecuteQuery(R"(
                    $rows = ListMap(ListFromRange(0, 500000), ($x) -> { RETURN AsStruct($x AS item); });
                    UPSERT INTO `/Root/olapStore/olapTable` (pk_int, field)
                    SELECT CAST(item AS Int64), CAST(item AS Utf8) FROM AS_TABLE($rows);
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            checkConfigRange(kikimr);

            auto tableClient = kikimr.GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, R"(
                SELECT COUNT(*) AS count
                FROM `/Root/olapStore/olapTable/.sys/primary_index_portion_stats`;
            )");
            const size_t portions = GetUint64(rows[0].at("count"));
            UNIT_ASSERT_VALUES_EQUAL(helper.GetQueryResult("SELECT COUNT(*) FROM `/Root/olapStore/olapTable`;"), "[[500000u]]");
            UNIT_ASSERT_VALUES_EQUAL(csController->GetCompactionStartedCounter().Val(), 0);
            return portions;
        };

        UNIT_ASSERT_GT(countPortionsWithOperationSizeLimit(1_MB), 3);
        UNIT_ASSERT_VALUES_EQUAL(countPortionsWithOperationSizeLimit(64_MB), 1);
    }

    Y_UNIT_TEST(RowSizeLimit) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableColumnShardConfig()->SetMaxRowSizeBytes(1000);
        TKikimrRunner kikimr(settings);
        auto queryClient = kikimr.GetQueryClient();

        TTypedLocalHelper helper("Utf8", kikimr);
        helper.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/RowSizeLimitTable` (
                id Int32 NOT NULL,
                field1 Utf8,
                field2 Utf8,
                PRIMARY KEY (id)
            )
            WITH (STORE = COLUMN);
        )");

        const auto execute = [&](const TString& query) {
            return queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        };
        const auto checkSuccess = [&](const TString& query) {
            const auto result = execute(query);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        // a rejected row is 4 bytes of the key, 600 bytes of field1 and 500 bytes of field2
        const auto checkRejected = [&](const TString& query) {
            const auto result = execute(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "row size of 1104 bytes exceeds the limit of 1000 bytes");
        };
        const auto value = [](const ui32 length) -> TString {
            return "'" + TString(length, 'a') + "'u";
        };
        const auto checkStored = [&](const ui32 rowsCount, const ui32 field2Length) {
            const TString expectedCount = TStringBuilder() << "[[" << rowsCount << "u]]";
            UNIT_ASSERT_VALUES_EQUAL(helper.GetQueryResult("SELECT COUNT(*) FROM `/Root/RowSizeLimitTable`;"), expectedCount);
            UNIT_ASSERT_VALUES_EQUAL(
                helper.GetQueryResult(TStringBuilder() << "SELECT COUNT(*) FROM `/Root/RowSizeLimitTable` WHERE id = 1 AND LENGTH(field1) = 600 "
                                                          "AND LENGTH(field2) = "
                                                       << field2Length << ";"),
                "[[1u]]");
        };

        checkSuccess(TStringBuilder() << "INSERT INTO `/Root/RowSizeLimitTable` (id, field1, field2) VALUES (1, " << value(600) << ", "
                                      << value(100) << ");");
        checkSuccess(TStringBuilder() << "UPDATE `/Root/RowSizeLimitTable` SET field2 = " << value(300) << " WHERE id = 1;");
        checkStored(1, 300);

        // the written values fit the limit, the row with the stored field1 does not
        checkRejected(TStringBuilder() << "UPDATE `/Root/RowSizeLimitTable` SET field2 = " << value(500) << " WHERE id = 1;");
        checkRejected(TStringBuilder() << "UPSERT INTO `/Root/RowSizeLimitTable` (id, field2) VALUES (1, " << value(500) << ");");
        checkRejected(TStringBuilder() << "INSERT INTO `/Root/RowSizeLimitTable` (id, field1, field2) VALUES (2, " << value(600) << ", "
                                       << value(500) << ");");
        checkStored(1, 300);

        const auto makeBatch = [](const i32 id, const ui32 field1Length, const ui32 field2Length) {
            arrow::Int32Builder ids;
            arrow::StringBuilder values1;
            arrow::StringBuilder values2;
            UNIT_ASSERT(ids.Append(id).ok());
            UNIT_ASSERT(values1.Append(std::string(field1Length, 'a')).ok());
            UNIT_ASSERT(values2.Append(std::string(field2Length, 'a')).ok());
            std::vector<std::shared_ptr<arrow::Array>> arrays(3);
            UNIT_ASSERT(ids.Finish(&arrays[0]).ok());
            UNIT_ASSERT(values1.Finish(&arrays[1]).ok());
            UNIT_ASSERT(values2.Finish(&arrays[2]).ok());
            const auto schema = arrow::schema({ arrow::field("id", arrow::int32(), false), arrow::field("field1", arrow::utf8()),
                arrow::field("field2", arrow::utf8()) });
            return arrow::RecordBatch::Make(schema, 1, arrays);
        };
        helper.SendDataViaActorSystem("/Root/RowSizeLimitTable", makeBatch(3, 10, 10));
        helper.SendDataViaActorSystem("/Root/RowSizeLimitTable", makeBatch(4, 600, 500), Ydb::StatusIds::BAD_REQUEST);
        checkStored(2, 300);
    }

    // A text that does not compress.
    TString RandomText(const ui32 length) {
        TReallyFastRng32 rng(length);
        TString result;
        for (ui32 i = 0; i < length; ++i) {
            result.push_back(static_cast<char>('a' + rng.Uniform(26)));
        }
        return result;
    }

    // A row can take more bytes in a blob than in the write. A JSON document keeps a string that repeats under many keys once,
    // the sub columns keep it for every key. Such a row is within the row size limit, the shard rejects it when it does not fit into a blob.
    Y_UNIT_TEST(JsonSubColumnsRowOverBlobSize) {
        // a blob is under 10 KiB with the settings of this controller
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TController>();
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto queryClient = kikimr.GetQueryClient();

        TTypedLocalHelper helper("Utf8", kikimr);
        helper.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/JsonTable` (
                id Int32 NOT NULL,
                doc JsonDocument,
                PRIMARY KEY (id)
            )
            WITH (STORE = COLUMN);
        )");
        helper.ExecuteSchemeQuery("ALTER OBJECT `/Root/JsonTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=doc, "
                                  "`DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`);");

        const auto upsertDocument = [&](const i32 id, const ui32 keysCount, const TString& value) {
            TStringBuilder query;
            query << "UPSERT INTO `/Root/JsonTable` (id, doc) VALUES (" << id << ", JsonDocument('{";
            for (ui32 i = 0; i < keysCount; ++i) {
                query << (i ? "," : "") << "\"key" << i << "\":\"" << value << "\"";
            }
            query << "}'));";
            return queryClient.ExecuteQuery(TString(query), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        };

        // a sub column of one row takes about 300 bytes besides its value, so 8 keys with short values are under 3 KiB
        {
            const auto result = upsertDocument(1, 1, RandomText(2000));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            const auto result = upsertDocument(2, 8, RandomText(10));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            // about 2 KiB in the write, 18 KiB in the sub columns
            const auto result = upsertDocument(3, 8, RandomText(2000));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "cannot split data for appropriate blobs size");
        }
        UNIT_ASSERT_VALUES_EQUAL(helper.GetQueryResult("SELECT COUNT(*) FROM `/Root/JsonTable`;"), "[[2u]]");
    }

    // The same for a bulk upsert, the shard collects such writes in a buffer: a value that does not fit into a blob rejects the write.
    Y_UNIT_TEST(BulkUpsertRowOverBlobSize) {
        // a blob is under 10 KiB with the settings of this controller
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TController>();
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TTypedLocalHelper helper("Utf8", kikimr);
        helper.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TextTable` (
                id Int32 NOT NULL,
                text Utf8,
                PRIMARY KEY (id)
            )
            WITH (STORE = COLUMN);
        )");

        const auto makeBatch = [](const i32 id, const ui32 textLength) {
            arrow::Int32Builder ids;
            arrow::StringBuilder texts;
            UNIT_ASSERT(ids.Append(id).ok());
            const TString text = RandomText(textLength);
            UNIT_ASSERT(texts.Append(text.data(), text.size()).ok());
            std::vector<std::shared_ptr<arrow::Array>> arrays(2);
            UNIT_ASSERT(ids.Finish(&arrays[0]).ok());
            UNIT_ASSERT(texts.Finish(&arrays[1]).ok());
            const auto schema = arrow::schema({ arrow::field("id", arrow::int32(), false), arrow::field("text", arrow::utf8()) });
            return arrow::RecordBatch::Make(schema, 1, arrays);
        };
        helper.SendDataViaActorSystem("/Root/TextTable", makeBatch(1, 6000));
        helper.SendDataViaActorSystem("/Root/TextTable", makeBatch(2, 20000), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(helper.GetQueryResult("SELECT COUNT(*) FROM `/Root/TextTable`;"), "[[1u]]");
    }

    class TPeakMemorySampler {
    private:
        const ui64 StartRss;
        std::atomic<bool> Stopped = false;
        std::atomic<ui64> PeakRss;
        std::atomic<ui64> PeakFiltersBytes = 0;
        std::thread Thread;

        static ui64 GetRss() {
            return NMemInfo::GetMemInfo().RSS;
        }

        static void UpdateMax(std::atomic<ui64>& peak, const ui64 value) {
            ui64 current = peak.load();
            while (value > current && !peak.compare_exchange_weak(current, value)) {
            }
        }

    public:
        TPeakMemorySampler()
            : StartRss(GetRss())
            , PeakRss(StartRss)
            , Thread([this]() {
                while (!Stopped.load()) {
                    UpdateMax(PeakRss, GetRss());
                    UpdateMax(PeakFiltersBytes, NOlap::TPKRangesFilter::GetFiltersTotalMemorySize());
                    Sleep(TDuration::MilliSeconds(5));
                }
            })
        {
        }

        ~TPeakMemorySampler() {
            Stop();
        }

        void Stop() {
            if (Thread.joinable()) {
                Stopped = true;
                Thread.join();
            }
        }

        ui64 GetRssGrowth() const {
            return PeakRss.load() - StartRss;
        }

        ui64 GetPeakFiltersBytes() const {
            return PeakFiltersBytes.load();
        }
    };

    // An UPSERT without some of the columns makes the shard read the stored rows of the batch before the write. That read must take
    // memory comparable to the write itself: a single write operation is up to 64 MB, and a node runs many of them at once (YDB-3871).
    Y_UNIT_TEST(UpsertWithAbsentColumnMemory) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TController>();
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::Compaction);

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        auto queryClient = kikimr.GetQueryClient();

        TTypedLocalHelper helper("Utf8", kikimr);
        for (const TString name : { "RestoreFull", "RestorePartial" }) {
            helper.ExecuteSchemeQuery(TStringBuilder() << "CREATE TABLE `/Root/" << name << R"(` (
                    ts Timestamp NOT NULL,
                    user_id Uint64 NOT NULL,
                    event_id Uint64 NOT NULL,
                    value Uint64,
                    extra Timestamp,
                    PRIMARY KEY (ts, user_id, event_id)
                )
                PARTITION BY HASH(user_id)
                WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )");
        }

        constexpr ui64 RowsCount = 500000;
        const auto upsert = [&](const TString& table, const bool withExtra) {
            const TString query = TStringBuilder() << R"(
                $rows = ListMap(ListFromRange(0ul, )" << RowsCount << R"(ul), ($x) -> { RETURN AsStruct($x AS item); });
                UPSERT INTO `/Root/)" << table << "` (ts, user_id, event_id, value" << (withExtra ? ", extra" : "") << R"()
                SELECT Unwrap(CAST(item AS Timestamp)) AS ts, item AS user_id, item AS event_id, item AS value)"
                << (withExtra ? ", Nothing(Timestamp?) AS extra" : "") << R"(
                FROM AS_TABLE($rows);
            )";
            const auto cpuTime = []() {
                const TRusage usage = TRusage::Get();
                return usage.Utime + usage.Stime;
            };
            TPeakMemorySampler sampler;
            const TInstant start = TInstant::Now();
            const TDuration cpuStart = cpuTime();
            const auto result = queryClient
                                    .ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                                        NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Minutes(5)))
                                    .ExtractValueSync();
            const TDuration cpu = cpuTime() - cpuStart;
            const TDuration duration = TInstant::Now() - start;
            sampler.Stop();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Cerr << "UPSERT INTO " << table << (withExtra ? " with all columns" : " without extra") << ": RSS growth "
                 << sampler.GetRssGrowth() / 1_MB << " MB, PK ranges filters accounted " << sampler.GetPeakFiltersBytes() / 1_MB << " MB, time "
                 << duration.MilliSeconds() << " ms, process CPU " << cpu.MilliSeconds() << " ms" << Endl;
            return sampler.GetRssGrowth();
        };

        // the first write sets the baseline: a later write may reuse the memory the allocator keeps, so its growth is not overstated
        const ui64 fullGrowth = upsert("RestoreFull", true);
        const ui64 partialNewGrowth = upsert("RestorePartial", false);
        const ui64 partialExistingGrowth = upsert("RestorePartial", false);
        UNIT_ASSERT_VALUES_EQUAL(helper.GetQueryResult("SELECT COUNT(*) FROM `/Root/RestorePartial`;"), "[[500000u]]");
        UNIT_ASSERT_LT_C(partialNewGrowth, 4 * fullGrowth, "an UPSERT without extra into an empty table takes "
            << partialNewGrowth / 1_MB << " MB, with all columns " << fullGrowth / 1_MB << " MB");
        UNIT_ASSERT_LT_C(partialExistingGrowth, 4 * fullGrowth, "an UPSERT without extra over stored rows takes "
            << partialExistingGrowth / 1_MB << " MB, with all columns " << fullGrowth / 1_MB << " MB");
    }

    Y_UNIT_TEST(MultiWriteInTimeDiffSchemas) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableColumnShardConfig()->SetWritingBufferDurationMs(15000);
        settings.AppConfig.MutableColumnShardConfig()->SetWritingBufferVolumeBytes(32_MB);
        settings.AppConfig.MutableColumnShardConfig()->SetBulkUpsertRequireAllColumns(false);
        settings.AppConfig.MutableColumnShardConfig()->SetOnlyBulkUpsertWritingBuffer(false);
        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NYDBTest::NColumnShard::TReadOnlyController>();
        TTypedLocalHelper helper("Utf8", "Utf8", kikimr);
        helper.CreateTestOlapTable();
        auto writeGuard = helper.StartWriting("/Root/olapStore/olapTable");
        writeGuard.FillTable("field", NArrow::NConstruction::TStringPoolFiller(1, 1, "aaa", 1), 0, 800000);
        Sleep(TDuration::Seconds(1));
        writeGuard.FillTable("field1", NArrow::NConstruction::TStringPoolFiller(1, 1, "bbb", 1), 0.5, 800000);
        Sleep(TDuration::Seconds(1));
        writeGuard.FillTable("field", NArrow::NConstruction::TStringPoolFiller(1, 1, "ccc", 1), 0.75, 800000);
        Sleep(TDuration::Seconds(1));
        writeGuard.Finalize();
        {
            auto selectQuery = TString(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT
                    field, count(*) as count,
                FROM `/Root/olapStore/olapTable`
                GROUP BY field
                ORDER BY field
            )");

            auto tableClient = kikimr.GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 200000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[0].at("field")), "");
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("count")), 400000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[1].at("field")), "aaa");
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("count")), 800000);
            UNIT_ASSERT_VALUES_EQUAL(GetUtf8(rows[2].at("field")), "ccc");
        }
        {
            auto selectQuery = TString(R"(
                SELECT COUNT(*) as count, MAX(PortionId) as portion_id, TabletId
                FROM `/Root/olapStore/olapTable/.sys/primary_index_portion_stats`
                GROUP BY TabletId
            )");

            auto tableClient = kikimr.GetTableClient();
            auto rows = ExecuteScanQuery(tableClient, selectQuery);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("count")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[0].at("portion_id")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[1].at("portion_id")), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetUint64(rows[2].at("portion_id")), 1);
        }
        YDB_LOG_VERIFY(csController->GetCompactionStartedCounter().Val() == 0);
    }

    Y_UNIT_TEST(WriteDeleteCleanGC) {
        auto csController = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<NKikimr::NOlap::TWaitCompactionController>();
        csController->SetSmallSizeDetector(1000000);
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::MilliSeconds(100));
        csController->DisableBackground(NKikimr::NYDBTest::ICSController::EBackground::GC);
        Singleton<NKikimr::NWrappers::NExternalStorage::TFakeExternalStorage>()->ResetWriteCounters();

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableColumnShardConfig()->SetMaxReadStaleness_ms(300000);

        TKikimrRunner kikimr(settings);
        // Shorten LongTx delays so MinSnapshotForNewReads advances quickly enough for GC
        // to run within the test's wait window. Total delay = 1+1+1+10 = 13s.
        auto& longTxConfig = kikimr.GetTestServer().GetRuntime()->GetAppData().LongTxServiceConfig;
        longTxConfig.SetLocalSnapshotPromotionTimeSeconds(1);
        longTxConfig.SetSnapshotsExchangeIntervalSeconds(1);
        longTxConfig.SetSnapshotsRegistryUpdateIntervalSeconds(1);
        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();
        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD, NKikimrServices::TX_COLUMNSHARD_BLOBS }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();
        auto tableClient = kikimr.GetTableClient();

        auto client = kikimr.GetQueryClient();

        {
            auto it = client
                          .ExecuteQuery(R"(
                INSERT INTO `/Root/olapStore/olapTable` (timestamp, uid, resource_id) VALUES (Timestamp('1970-01-01T00:00:00Z'), 'a', '0');
                INSERT INTO `/Root/olapStore/olapTable` (timestamp, uid, resource_id) VALUES (Timestamp('1970-01-01T00:00:01Z'), 'a', 'test');
                INSERT INTO `/Root/olapStore/olapTable` (timestamp, uid, resource_id) VALUES (Timestamp('1970-01-01T00:00:02Z'), 'a', 't');
            )",
                              NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                          .ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        while (csController->GetCompactionStartedCounter().Val() == 0) {
            Cerr << "Wait compaction..." << Endl;
            Sleep(TDuration::Seconds(2));
        }
        {
            const TInstant start = TInstant::Now();
            while (
                !Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() && TInstant::Now() - start < TDuration::Seconds(10)) {
                Cerr << "Wait size in memory... " << Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() << Endl;
                Sleep(TDuration::Seconds(2));
            }
            YDB_LOG_VERIFY(Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());
        }
        {
            auto it = client
                          .ExecuteQuery(R"(
                DELETE FROM `/Root/olapStore/olapTable` ON SELECT CAST(0u AS Timestamp) AS timestamp, Unwrap(CAST('a' AS Utf8)) AS uid;
                DELETE FROM `/Root/olapStore/olapTable`;
            )",
                              NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                          .ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        csController->SetOverrideMaxReadStaleness(TDuration::Zero());
        csController->EnableBackground(NKikimr::NYDBTest::ICSController::EBackground::GC);
        {
            const TInstant start = TInstant::Now();
            while (
                Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() && TInstant::Now() - start < TDuration::Seconds(30)) {
                Cerr << "Wait empty... " << Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize() << Endl;
                Sleep(TDuration::Seconds(2));
            }
            YDB_LOG_VERIFY(!Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());
        }
    }

    Y_UNIT_TEST(TestInsertDataIntegrityViolation) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        auto queryClient = kikimr.GetQueryClient();

        TTypedLocalHelper helper("Utf8", kikimr);
        helper.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/IntegrityTestTable` (
                id Int32 NOT NULL,
                uint_field Uint32 NOT NULL,
                PRIMARY KEY (id)
            )
            WITH (
                STORE = COLUMN)
            ;
        )");

        auto tableClient = kikimr.GetTableClient();

        {
            auto result = queryClient.ExecuteQuery(R"(
                INSERT INTO `/Root/IntegrityTestTable` (id, uint_field) VALUES
                (1, 100),
                (2, 200);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = queryClient.ExecuteQuery("SELECT * FROM `/Root/IntegrityTestTable` ORDER BY id",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto resultSet = result.GetResultSetParser(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);

            resultSet.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetInt32(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(1).GetUint32(), 100);

            resultSet.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetInt32(), 2);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(1).GetUint32(), 200);
        }

        {
            TStringBuilder insertQuery;
            insertQuery << "INSERT INTO `/Root/IntegrityTestTable` (id, uint_field) VALUES ";
            for (int i = 3; i <= 101; ++i) {
                if (i > 3) insertQuery << ", ";
                insertQuery << "(" << i << ", " << (i * 10) << ")";
            }

            insertQuery << ", (102, -1)";
            auto result = queryClient.ExecuteQuery(insertQuery,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), "INSERT should have failed with data integrity violation");
            Cerr << "Expected error caught: " << result.GetIssues().ToString() << Endl; // Intentionally inserting -1 as invalid data to trigger a data type violation for Uint32 field.
        }

        {
            auto result = queryClient.ExecuteQuery("SELECT COUNT(*) as count FROM `/Root/IntegrityTestTable`",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            auto resultSet = result.GetResultSetParser(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);

            resultSet.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetUint64(), 2);
        }

        {
            auto result = queryClient.ExecuteQuery("SELECT * FROM `/Root/IntegrityTestTable` ORDER BY id",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto resultSet = result.GetResultSetParser(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);

            resultSet.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetInt32(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(1).GetUint32(), 100);

            resultSet.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetInt32(), 2);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(1).GetUint32(), 200);
        }
    }
}

}   // namespace NKikimr::NKqp
