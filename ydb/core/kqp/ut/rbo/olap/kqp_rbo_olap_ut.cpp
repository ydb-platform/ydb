#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>
#include <ydb/core/kqp/ut/olap/helpers/test_case.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>
#include <ydb/core/tx/columnshard/defs.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/wrappers/fake_storage.h>
#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/plan2svg/plan2svg.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <yql/essentials/core/pg_settings/guc_settings.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>
#include <yql/essentials/parser/pg_wrapper/interface/codec.h>
#include <yql/essentials/utils/log/log.h>
#include <ydb/public/lib/ut_helpers/ut_helpers_query.h>
#include <ydb/public/lib/ydb_cli/common/format.h>
#include <util/system/env.h>
#include <util/stream/str.h>
#include <ydb/public/lib/ydb_cli/common/format.h>

#include <ctime>
#include <regex>
#include <fstream>

namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;
using namespace NYdb;
using namespace NYdb::NTable;
using namespace NStat;
}

namespace NKikimr {
namespace NKqp {
using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(KqpRboOlap) {

    Y_UNIT_TEST(SimpleQueryOlapStats) {
        auto settings = TKikimrSettings()
            .SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2);

        auto client = kikimr.GetTableClient();

        {
            TStreamExecScanQuerySettings settings;
            settings.CollectQueryStats(ECollectQueryStatsMode::Full);
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1
                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                ORDER BY `resource_id`, `timestamp`
            )", settings).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            NJson::TJsonValue jsonStat;
            CollectRows(it, &jsonStat);
            UNIT_ASSERT(!jsonStat.IsNull());
            const TString plan = jsonStat.GetStringRobust();
            Cerr << plan << Endl;
            UNIT_ASSERT(plan.find("NodesScanShards") == TString::npos);
        }

        {
            TStreamExecScanQuerySettings settings;
            settings.CollectQueryStats(ECollectQueryStatsMode::Profile);
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1
                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                ORDER BY `resource_id`, `timestamp`
            )", settings).GetValueSync();
            NJson::TJsonValue jsonStat;
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CollectRows(it, &jsonStat);
            const TString plan = jsonStat.GetStringRobust();
            Cerr << plan << Endl;
            UNIT_ASSERT(plan.find("NodesScanShards") != TString::npos);
        }
    }

    Y_UNIT_TEST(StatsSysViewOrderByPKWithLimit) {
        constexpr ui64 portionsCount = 3;
        constexpr ui64 limit = 3;
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
        csController->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable("olapTable", "olapStore", 1, 1);
        for (ui64 i = 0; i < portionsCount; ++i) {
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000 + i * 10000, 1000);
        }

        auto tableClient = kikimr.GetTableClient();
        const TString sysViewPath = "/Root/olapStore/olapTable/.sys/primary_index_stats";
        UNIT_ASSERT_VALUES_EQUAL(ExecuteScanQuery(tableClient, "SELECT DISTINCT PortionId FROM `" + sysViewPath + "`").size(), portionsCount);
        NYdb::NTable::TStreamExecScanQuerySettings scanSettings;
        scanSettings.CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Full);
        for (const TStringBuf direction : {"ASC"sv, "DESC"sv}) {
            const TString query = TStringBuilder()
                << "SELECT PathId, TabletId, PortionId FROM `" << sysViewPath << "` ORDER BY PathId " << direction
                << ", TabletId " << direction << ", PortionId " << direction << " LIMIT " << limit;
            auto stream = tableClient.StreamExecuteScanQuery(query, scanSettings).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
            const auto result = CollectStreamResult(stream);
            UNIT_ASSERT_VALUES_EQUAL_C(result.RowsCount, limit, direction);
            UNIT_ASSERT(result.QueryStats);
            // Count rows entering KQP, before its own TopSort and LIMIT can hide a missing pushdown.
            AssertTableStats(*result.QueryStats, sysViewPath, {.ExpectedReads = limit});
        }
    }

    Y_UNIT_TEST_TWIN(ExplainSharedStageOnce, Analyze) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable();

        NYdb::NQuery::TExecuteQuerySettings querySettings;
        if (Analyze) {
            querySettings.StatsMode(NYdb::NQuery::EStatsMode::Full);
        } else {
            querySettings.ExecMode(NYdb::NQuery::EExecMode::Explain);
        }
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            SELECT COUNT(DISTINCT resource_id), COUNT(*)
            FROM `/Root/olapStore/olapTable`;
        )", NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        UNIT_ASSERT(result.GetStats()->GetPlan());

        NJson::TJsonValue planJson;
        NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &planJson, true);
        const auto& plan = planJson.GetMapSafe().at("Plan");
        UNIT_ASSERT_C(ValidatePlanNodeIds(plan), plan);

        THashSet<TString> stageGuids;
        for (const auto& guid : FindPlanNodes(plan, "StageGuid")) {
            UNIT_ASSERT_C(stageGuids.insert(guid.GetStringSafe()).second, plan);
        }

        const auto cteReferences = FindPlanNodes(plan, "CTE Name");
        UNIT_ASSERT_C(!cteReferences.empty(), plan);
        for (const auto& cte : cteReferences) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                CountPlanNodesByKv(plan, "Subplan Name", "CTE " + cte.GetStringSafe()), 1, plan);
        }

        NPlan2Svg::TPlanVisualizer visualizer;
        visualizer.LoadPlans(plan);
        UNIT_ASSERT(visualizer.PrintSvg().StartsWith("<svg"));
    }

    void CreateTableOfAllTypes(TKikimrRunner& kikimr) {
        auto& legacyClient = kikimr.GetTestClient();

        legacyClient.CreateOlapStore("/Root", R"(
                                     Name: "olapStore"
                                     ColumnShardCount: 1
                                     SchemaPresets {
                                         Name: "default"
                                         Schema {
                                             Columns { Name: "key" Type: "Int32" NotNull: true }
                                             #Columns { Name: "Bool_column" Type: "Bool" }
                                             # Int8, Int16, UInt8, UInt16 is not supported by engine
                                             Columns { Name: "Int8_column" Type: "Int32" }
                                             Columns { Name: "Int16_column" Type: "Int32" }
                                             Columns { Name: "Int32_column" Type: "Int32" }
                                             Columns { Name: "Int64_column" Type: "Int64" }
                                             Columns { Name: "UInt8_column" Type: "Uint32" }
                                             Columns { Name: "UInt16_column" Type: "Uint32" }
                                             Columns { Name: "UInt32_column" Type: "Uint32" }
                                             Columns { Name: "UInt64_column" Type: "Uint64" }
                                             Columns { Name: "Double_column" Type: "Double" }
                                             Columns { Name: "Float_column" Type: "Float" }
                                             #Columns { Name: "Decimal_column" Type: "Decimal" }
                                             Columns { Name: "String_column" Type: "String" }
                                             Columns { Name: "Utf8_column" Type: "Utf8" }
                                             Columns { Name: "Json_column" Type: "Json" }
                                             Columns { Name: "Yson_column" Type: "Yson" }
                                             Columns { Name: "Timestamp_column" Type: "Timestamp" }
                                             Columns { Name: "Date_column" Type: "Date" }
                                             Columns { Name: "Datetime_column" Type: "Datetime" }
                                             #Columns { Name: "Interval_column" Type: "Interval" }
                                             KeyColumnNames: "key"
                                         }
                                     }
        )");

        legacyClient.CreateColumnTable("/Root/olapStore", R"(
            Name: "OlapParametersTable"
            ColumnShardCount: 1
        )");
        legacyClient.Ls("/Root");
        legacyClient.Ls("/Root/olapStore");
        legacyClient.Ls("/Root/olapStore/OlapParametersTable");
    }

    std::map<std::string, TParams> CreateParametersOfAllTypes(NYdb::NTable::TTableClient& tableClient) {
         return {
#if 0
            {
                "Bool",
                tableClient.GetParamsBuilder().AddParam("$in_value").Bool(false).Build().Build()
            },
#endif
            {
                "Int8",
                tableClient.GetParamsBuilder().AddParam("$in_value").Int8(0).Build().Build()
            },
            {
                "Int16",
                tableClient.GetParamsBuilder().AddParam("$in_value").Int16(0).Build().Build()
            },
            {
                "Int32",
                tableClient.GetParamsBuilder().AddParam("$in_value").Int32(0).Build().Build()
            },
            {
                "Int64",
                tableClient.GetParamsBuilder().AddParam("$in_value").Int64(0).Build().Build()
            },
            {
                "UInt8",
                tableClient.GetParamsBuilder().AddParam("$in_value").Uint8(0).Build().Build()
            },
            {
                "UInt16",
                tableClient.GetParamsBuilder().AddParam("$in_value").Uint16(0).Build().Build()
            },
            {
                "UInt32",
                tableClient.GetParamsBuilder().AddParam("$in_value").Uint32(0).Build().Build()
            },
            {
                "UInt64",
                tableClient.GetParamsBuilder().AddParam("$in_value").Uint64(0).Build().Build()
            },
            {
                "Float",
                tableClient.GetParamsBuilder().AddParam("$in_value").Float(0).Build().Build()
            },
            {
                "Double",
                tableClient.GetParamsBuilder().AddParam("$in_value").Double(0).Build().Build()
            },
            {
                "String",
                tableClient.GetParamsBuilder().AddParam("$in_value").String("XX").Build().Build()
            },
            {
                "Utf8",
                tableClient.GetParamsBuilder().AddParam("$in_value").Utf8("XX").Build().Build()
            },
            {
                "Timestamp",
                tableClient.GetParamsBuilder().AddParam("$in_value").Timestamp(TInstant::Now()).Build().Build()
            },
            {
                "Date",
                tableClient.GetParamsBuilder().AddParam("$in_value").Date(TInstant::Now()).Build().Build()
            },
            {
                "Datetime",
                tableClient.GetParamsBuilder().AddParam("$in_value").Datetime(TInstant::Now()).Build().Build()
            },
#if 0
            {
                "Interval",
                tableClient.GetParamsBuilder().AddParam("$in_value").Interval(1010).Build().Build()
            },
            {
                "Decimal(12,9)",
                tableClient.GetParamsBuilder().AddParam("$in_value").Decimal(TDecimalValue("10.123456789", 12, 9)).Build().Build()
            },
            {
                "Json",
                tableClient.GetParamsBuilder().AddParam("$in_value").Json(R"({"XX":"YY"})").Build().Build()
            },
            {
                "Yson",
                tableClient.GetParamsBuilder().AddParam("$in_value").Yson("[[[]]]").Build().Build()
            },
#endif
        };
    }

    TString BuildQuery(const TString& predicate, bool pushEnabled) {
        TStringBuilder qBuilder;
        qBuilder << "PRAGMA Kikimr.OptEnableOlapPushdown = '" << (pushEnabled ? "true" : "false") << "';" << Endl;
        qBuilder << "SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE ";
        qBuilder << predicate;
        qBuilder << " ORDER BY `timestamp`";
        return qBuilder;
    };

    Y_UNIT_TEST(PredicatePushdown) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(false);
        constexpr bool logQueries = false;
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 5, true);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();

        std::vector<TString> testData = {
            R"(`resource_id` != "10001" XOR "XXX" == "YYY")",
            R"(`resource_id` = `uid`)",
            R"(`resource_id` != `uid`)",
            R"(`resource_id` = "10001")",
            R"(`resource_id` != "10001")",
            R"("XXX" == "YYY" OR `resource_id` != "10001")",
            R"(`level` = 1)",
            R"(`level` = Int8("1"))",
            R"(`level` = Int16("1"))",
            R"(`level` = Int32("1"))",
            R"(`level` > Int32("3"))",
            R"(`level` < Int32("1"))",
            R"(`level` >= Int32("4"))",
            R"(`level` <= Int32("0"))",
            R"(`level` != Int32("0"))",
            R"(`level` + `level` <= Int32("0"))",
            R"(`level` <= `level`)",
            R"((`level`, `uid`, `resource_id`) = (Int32("1"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) > (Int32("1"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) > (Int32("1"), "uid_3000000", "10001"))",
            R"((`level`, `uid`, `resource_id`) < (Int32("1"), "uid_3000002", "10001"))",
            R"((`level`, `uid`, `resource_id`) >= (Int32("2"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) >= (Int32("1"), "uid_3000002", "10001"))",
            R"((`level`, `uid`, `resource_id`) >= (Int32("1"), "uid_3000001", "10002"))",
            R"((`level`, `uid`, `resource_id`) >= (Int32("1"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) <= (Int32("2"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) <= (Int32("1"), "uid_3000002", "10001"))",
            R"((`level`, `uid`, `resource_id`) <= (Int32("1"), "uid_3000001", "10002"))",
            R"((`level`, `uid`, `resource_id`) <= (Int32("1"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) != (Int32("1"), "uid_3000001", "10001"))",
            R"((`level`, `uid`, `resource_id`) != (Int32("0"), "uid_3000001", "10011"))",
            R"(`level` = 0 OR `level` = 2 OR `level` = 1)",
            R"(`level` = 0 OR (`level` = 2 AND `uid` = "uid_3000002"))",
            R"(`level` = 0 OR NOT(`level` = 2 AND `uid` = "uid_3000002"))",
            R"(`level` = 0 AND (`uid` = "uid_3000000" OR `uid` = "uid_3000002"))",
            R"(`level` = 0 AND NOT(`uid` = "uid_3000000" OR `uid` = "uid_3000002"))",
            R"(`level` = 0 OR `uid` = "uid_3000003")",
            R"(`level` = 0 AND `uid` = "uid_3000003")",
            R"(`level` = 0 AND `uid` = "uid_3000000")",
            R"((`level`, `uid`) > (Int32("2"), "uid_3000004") OR (`level`, `uid`) < (Int32("1"), "uid_3000002"))",
            R"(Int32("3") > `level`)",
            R"((Int32("1"), "uid_3000001", "10001") = (`level`, `uid`, `resource_id`))",
            //R"((Int32("1"), `uid`, "10001") = (`level`, "uid_3000001", `resource_id`))",
            R"(`level` = 0 AND "uid_3000000" = `uid`)",
            R"(`uid` > `resource_id`)",
            R"(`level` IS NULL)",
            R"(`level` IS NOT NULL)",
            R"(`message` IS NULL)",
            R"(`message` IS NOT NULL)",
            R"((`level`, `uid`) > (Int32("1"), NULL))",
            R"((`level`, `uid`) != (Int32("1"), NULL))",
            R"(`level` >= CAST("2" As Int32))",
            R"(CAST("2" As Int32) >= `level`)",
            R"(`uid` LIKE "%30000%")",
            R"(`uid` LIKE "uid%")",
            R"(`uid` LIKE "%001")",
            R"(`uid` LIKE "uid%001")",
            R"(`level` + 2 < 5)",
            R"(`level` - 2 >= 1)",
            R"(`level` * 3 > 4)",
            R"(`level` / 2 <= 1)",
            R"(`level` % 3 != 1)",
            R"(-`level` < -2)",
            R"(Abs(`level` - 3) >= 1)",
            R"(LENGTH(`message`) > 1037)",
            R"(LENGTH(`uid`) > 1 OR `resource_id` = "10001")",
            R"((LENGTH(`uid`) > 2 AND `resource_id` = "10001") OR `resource_id` = "10002")",
            R"((LENGTH(`uid`) > 3 OR `resource_id` = "10002") AND (LENGTH(`uid`) < 15 OR `resource_id` = "10001"))",
            R"(NOT(LENGTH(`uid`) > 0 AND `resource_id` = "10001"))",
            R"(NOT(LENGTH(`uid`) > 0 OR `resource_id` = "10001"))",
            R"(`level` IS NULL OR `message` IS NULL)",
            R"(`level` IS NOT NULL AND `message` IS NULL)",
            R"(`level` IS NULL AND `message` IS NOT NULL)",
            R"(`level` IS NOT NULL AND `message` IS NOT NULL)",
            R"(`level` IS NULL XOR `message` IS NOT NULL)",
            R"(`level` IS NULL XOR `message` IS NULL)",
            R"(`level` + 2. < 5.f)",
            R"(`level` - 2.f >= 1.)",
            R"(`level` * 3. > 4.f)",
            R"(`level` / 2.f <= 1.)",
            R"(`level` % 3. != 1.f)",
            R"(`timestamp` >= Timestamp("1970-01-01T00:00:03.000001Z") AND `level` < 4)",
            R"(IF(`level` > 3, -`level`, +`level`) < 2)",
            R"(StartsWith(`message` ?? `resource_id`, "10000"))",
            R"(NOT EndsWith(`message` ?? `resource_id`, "xxx"))",
            // Do not work even without olap pushdown.
            //R"(ChooseMembers(TableRow(), ['level', 'uid', 'resource_id']) == <|level:1, uid:"uid_3000001", resource_id:"10001"|>)",
            //R"(ChooseMembers(TableRow(), ['level', 'uid', 'resource_id']) != <|level:1, uid:"uid_3000001", resource_id:"10001"|>)",
            R"(`uid` LIKE "_id%000_")",
            R"(`uid` ILIKE "UID%002")",

            R"(Udf(String::_yql_AsciiEqualsIgnoreCase)(`uid`,  "UI"))",
            R"(Udf(String::Contains)(`uid`,  "UI"))",
            R"(Udf(String::_yql_AsciiContainsIgnoreCase)(`uid`,  "UI"))",
            R"(Udf(String::StartsWith)(`uid`,  "UI"))",
            R"(Udf(String::_yql_AsciiStartsWithIgnoreCase)(`uid`,  "UI"))",
            R"(Udf(String::EndsWith)(`uid`,  "UI"))",
            R"(Udf(String::_yql_AsciiEndsWithIgnoreCase)(`uid`,  "UI"))",
        };

        for (const auto& predicate: testData) {
            auto normalQuery = BuildQuery(predicate, false);
            auto pushQuery = BuildQuery(predicate, true);

            Cerr << "--- Run normal query ---\n";
            Cerr << normalQuery << Endl;
            auto it = tableClient.StreamExecuteScanQuery(normalQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto goodResult = CollectStreamResult(it);

            Cerr << "--- Run pushed down query ---\n";
            Cerr << pushQuery << Endl;
            it = tableClient.StreamExecuteScanQuery(pushQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto pushResult = CollectStreamResult(it);

            if (logQueries) {
                Cerr << "Query: " << normalQuery << Endl;
                Cerr << "Expected: " << goodResult.ResultSetYson << Endl;
                Cerr << "Received: " << pushResult.ResultSetYson << Endl;
            }

            CompareYson(goodResult.ResultSetYson, pushResult.ResultSetYson);

            it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            auto result = CollectStreamResult(it);
            auto ast = result.QueryStats->Getquery_ast();

            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                          TStringBuilder() << "Predicate not pushed down. Query: " << pushQuery);
        }
    }

    // Unit tests for datetime pushdowns in query service
    Y_UNIT_TEST(PredicatePushdown_Datetime_QS) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session2 = result.GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/foo` (
                id	Int64	NOT NULL,
                dt      Date,
                dt32    Date32,
                dtm     DateTime,
                dtm64   DateTime64,
                ts      Timestamp,
                ts64    Timestamp64,
                --inter  Interval, -- NOT SUPPORTED?
                inter64  Interval64,
                primary key(id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT(res.IsSuccess());

        std::vector<TString> testData = {
            // TPC-H Datetime predicates. Commented out predicates currently fail, need to be fixed
            // TPCH Q1:
            R"(CAST(dt AS Timestamp) <= (CAST('1998-12-01' AS Date) - Interval("P100D")))",
            R"(CAST(dt AS Timestamp64) <= (CAST('1998-12-01' AS Date) - Interval("P100D")))",

            R"(CAST(dt32 AS Timestamp) <= (CAST('1998-12-01' AS Date) - Interval("P100D")))",
            R"(CAST(dt32 AS Timestamp) <= (CAST('1998-12-01' AS Date32) - Interval("P100D")))",
            R"(CAST(dt32 AS Timestamp) <= (CAST('1998-12-01' AS Date32) - Interval64("P100D")))",
            R"(CAST(dt32 AS Timestamp64) <= (CAST('1998-12-01' AS Date32) - Interval64("P100D")))",

            // TPCH Q6:
            R"(cast(dt as Timestamp) < (Date("1995-01-01") + Interval("P365D")))",

            // Other tests:

            R"(dt <= (CAST('1998-12-01' AS Date) - Interval("P100D")))",
            R"(dt32 <= (CAST('1998-12-01' AS Date) - Interval("P100D")))",
            R"(dt <= (CAST('1998-12-01' AS Date32) - Interval64("P100D")))",

            R"(CAST(dt as Timestamp) <= dt - inter64)",
            R"(CAST(dt as Timestamp64) <= dt - inter64)",
            R"(CAST(dt as Timestamp64) <= dt32 - inter64)",
            R"(dt <= dt - inter64)",
            R"(dt32 <= dt - inter64)",
            R"(CAST(dt32 as Date) <= dt - inter64)",
            R"(dt <= dt - CAST(inter64 as Interval))",
            R"(dt32 <= dt32 - inter64)",
            R"(dt32 <= ts64 - inter64)",

            R"(dt <= CAST('2001-01-01' as Date))",
            R"(dt <= Date('2001-01-01'))",

            R"((`dt`, `id`) >= (CAST('1998-12-01' AS Date) - Interval64("P100D"), 3))",
            R"((`ts`, `id`) >= (Timestamp("1970-01-01T00:00:03.000001Z"), 3))",
            R"((`dt32`, `id`) >= (CAST('1998-12-01' AS Date32), 3))",
            R"((`dtm`, `id`) >= (CAST('1998-12-01' AS DateTime), 3))",
            R"((`dtm64`, `id`) >= (CAST('1998-12-01' AS DateTime64), 3))",
            R"((`ts64`, `id`) >= (Timestamp("1970-01-01T00:00:03.000001Z"), 3))",
            R"(dt >= dt)",
        };

        std::vector<TString> testDataBlocks = {
            // 1. Compare
            // 1.1 Column and Constant expr
            R"(dt <= Date('2001-01-01'))",
            R"(dt32 <= Date32('2001-01-01'))",
            R"(dtm >= DateTime('1998-12-01T15:30:00Z'))",
            R"(dtm64 >= DateTime64('1998-12-01T15:30:00Z'))",
            R"(ts64 >= Timestamp64("1970-01-01T00:00:03.000001Z"))",
            R"(ts >= Timestamp("1970-01-01T00:00:03.000001Z"))",
            R"(inter64 >= Interval64("P100D"))",

            // Right side simplified and `just` added.
            R"(dt <= (Date('2001-01-01') - Interval("P100D")))",
            R"(dt32 <= (Date32('2001-01-01') - Interval("P100D")))",
            R"(dtm <= (DateTime('1998-12-01T15:30:00Z') - Interval("P100D")))",
            R"(dtm64 <= (DateTime64('1998-12-01T15:30:00Z') - Interval("P100D")))",
            R"(ts64 >= (Timestamp64("1970-01-01T00:00:03.000001Z") - Interval("P100D")))",
            // R"(ts >= (Timestamp("1970-01-01T00:00:03.000001Z") - Interval("P100D")))", Olap apply?
            R"(inter64 >= (Interval("P100D") - Interval("P20D")))",

            // 1.2 Column and Column
            R"(dtm >= dt)",
            R"(dtm >= dt32)",
            R"(dtm64 >= dtm)",
            R"(dt >= ts)",
            R"(dt >= ts64)",

            // 2. Arithmetic
            R"(dt <= dt - inter64)",
            R"(dt <= dt - Interval("P100D"))",
            R"(dt32 <= dt32 - inter64)",
            R"(dt32 <= dt32 - Interval("P100D"))",
            R"(dtm <= dtm - inter64)",
            R"(dtm <= dtm - Interval("P100D"))",
            R"(dtm64 <= dtm64 - inter64)",
            R"(dtm64 <= dtm64 - Interval("P100D"))",
            R"(ts <= ts - inter64)",
            R"(ts <= ts - Interval("P100D"))",
            R"(ts64 <= ts64 - inter64)",
            R"(ts64 <= ts64 - Interval("P100D"))",

            R"(inter64 <= dt - Date('2001-01-01'))",
            R"(inter64 <= dt32 - Date32('2001-01-01'))",
            R"(inter64 <= dtm - DateTime('1998-12-01T15:30:00Z'))",
            R"(inter64 <= dtm64 - DateTime64('1998-12-01T15:30:00Z'))",
            R"(inter64 <= ts - Timestamp("1970-01-01T00:00:03.000001Z"))",
            R"(inter64 <= ts64 - Timestamp64("1970-01-01T00:00:03.000001Z"))",
        };

        auto queryPrefix = R"(
                SELECT * FROM `/Root/foo`
                WHERE
            )";

        for (const auto& predicate : testData) {
            auto query = queryPrefix + predicate + ";";
            Cerr << "Running query: " << query << "\n";
            auto result =
                session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            TString plan = *result.GetStats()->GetPlan();
            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos, TStringBuilder() << "Predicate not pushed down. Query: " << query);
            result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        for (const auto& predicate : testDataBlocks) {
            auto query = queryPrefix + predicate + ";";
            Cerr << "Running query: " << query << "\n";
            auto result =
                session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            TString plan = *result.GetStats()->GetPlan();
            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos, TStringBuilder() << "Predicate not pushed down. Query: " << query);
            UNIT_ASSERT_C(ast.find("KqpOlapApply") == std::string::npos, TStringBuilder() << "Predicate pushed by scalar apply. Query: " << query);
            result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(SimpleLookupOlap) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2);
        auto client = kikimr.GetTableClient();
        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` == CAST(1000000 AS Timestamp)
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u]])");
        }
    }

    Y_UNIT_TEST(SimpleRangeOlap) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2);

        auto client = kikimr.GetTableClient();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` >= CAST(1000000 AS Timestamp)
                  AND `timestamp` <= CAST(2000000 AS Timestamp)
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u];[["1"];1000001u]])");
        }
    }

    Y_UNIT_TEST(CompositeRangeOlap) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2);

        auto client = kikimr.GetTableClient();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` >= CAST(1000000 AS Timestamp)
                    AND `timestamp` < CAST(1000001 AS Timestamp)
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` >= CAST(1000000 AS Timestamp)
                    AND `timestamp` <= CAST(1000001 AS Timestamp)
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u];[["1"];1000001u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` > CAST(1000000 AS Timestamp)
                    AND `timestamp` <= CAST(1000001 AS Timestamp)
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["1"];1000001u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` >= CAST(1000000 AS Timestamp)
                    AND `resource_id` == "0"
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` <= CAST(1000001 AS Timestamp)
                    AND `resource_id` == "1"
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["1"];1000001u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` > CAST(1000000 AS Timestamp)
                    AND `resource_id` == "1"
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["1"];1000001u]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT `resource_id`, `timestamp`
                FROM `/Root/olapStore/olapTable`
                WHERE `timestamp` < CAST(1000001 AS Timestamp)
                    AND `resource_id` == "0"
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;

            CompareYson(result, R"([[["0"];1000000u]])");
        }
    }

   Y_UNIT_TEST(EmptyRange) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings()
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 1000);

        auto tableClient = kikimr.GetTableClient();

        auto it = tableClient.StreamExecuteScanQuery(R"(
            --!syntax_v1

            SELECT *
            FROM `/Root/olapStore/olapTable`
            WHERE `timestamp` < CAST(3000001 AS Timestamp) AND `timestamp` > CAST(3000005 AS Timestamp)
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(StreamResultToYson(it), "[]");
    }

    Y_UNIT_TEST(PushdownFilter) {
        static bool enableLog = false;

        auto doTest = [](std::optional<bool> viaPragma, bool pushdownPresent) {
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
            auto settings = TKikimrSettings(appConfig)
                .SetWithSampleTables(false);

            if (enableLog) {
                Cerr << "Run test:" << Endl;
                Cerr << "viaPragma is " << (viaPragma.has_value() ? "" : "not ") << "present.";
                if (viaPragma.has_value()) {
                    Cerr << " Value: " << viaPragma.value();
                }
                Cerr << Endl;
                Cerr << "Expected result: " << pushdownPresent << Endl;
            }

            TKikimrRunner kikimr(settings);
            kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

            auto client = kikimr.GetTableClient();

            TLocalHelper(kikimr).CreateTestOlapTable();
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 10);

            TStreamExecScanQuerySettings scanSettings;
            scanSettings.Explain(true);

            {
                TString query = TString(R"(
                    --!syntax_v1
                    SELECT * FROM `/Root/olapStore/olapTable` WHERE resource_id = "5"u;
                )");

                if (viaPragma.has_value() && !viaPragma.value()) {
                    TString pragma = TString(R"(
                        PRAGMA Kikimr.OptEnableOlapPushdown = "false";
                    )");
                    query = pragma + query;
                }

                auto it = client.StreamExecuteScanQuery(query).GetValueSync();

                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                TString result = StreamResultToYson(it);

                /* FIXME: wrong column order.
                CompareYson(result, R"([[
                    [0];
                    ["some prefix xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"];
                    [5000u];
                    ["5"];
                    1000005u;
                    "uid_1000005"
                    ]])");
                */
            }
        };

        TVector<std::tuple<std::optional<bool>, bool>> testData = {
            {std::nullopt, true},
            {false, false},
            {true, true},
        };

        for (auto &data: testData) {
            doTest(std::get<0>(data), std::get<1>(data));
        }
    }

    Y_UNIT_TEST(CheckEarlyFilterOnEmptySelect) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        ui32 rowsCount = 0;
        {
            ui32 i = 0;
            const ui32 rowsPack = 20;
            const TInstant start = Now();
            while (!csController->GetCompactionFinishedCounter().Val() && Now() - start < TDuration::Seconds(100)) {
                WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000 + i * rowsPack, rowsPack);
                ++i;
                rowsCount += rowsPack;
            }
        }
        Sleep(TDuration::Seconds(10));
        auto tableClient = kikimr.GetTableClient();
        auto selectQuery = TString(R"(
            SELECT * FROM `/Root/olapStore/olapTable`
            WHERE uid='dsfdfsd'
            LIMIT 10;
        )");

        auto rows = ExecuteScanQuery(tableClient, selectQuery);
        Cerr << csController->GetFilteredRecordsCount().Val() << Endl;
        Y_ABORT_UNLESS(csController->GetFilteredRecordsCount().Val() * 10 <= rowsCount);
        UNIT_ASSERT(rows.size() == 0);
    }

    Y_UNIT_TEST(ExtractRangesSimple) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverrideMemoryLimitForPortionReading(10000000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2000);

        auto tableClient = kikimr.GetTableClient();
        {
            auto alterQuery = TStringBuilder() <<
                              R"(
                ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }
        auto selectQuery = TString(R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable`
                WHERE
                    (`timestamp` < CAST(1000100 AS Timestamp) AND `timestamp` > CAST(1000095 AS Timestamp))
                    AND (`uid` != 'uuu')
                ORDER BY `timestamp`
                LIMIT 1000;
        )");

        auto rows = ExecuteScanQuery(tableClient, selectQuery);

        TInstant tsPrev = TInstant::MicroSeconds(1000000);

        std::set<ui64> results = { 1000096, 1000097, 1000098, 1000099, 1000999, 1001000 };
        for (const auto& r : rows) {
            TInstant ts = GetTimestamp(r.at("timestamp"));
            UNIT_ASSERT_GE_C(ts, tsPrev, "result is not sorted in ASC order");
            UNIT_ASSERT(results.erase(ts.GetValue()));
            tsPrev = ts;
        }
        UNIT_ASSERT(rows.size() == 4);
    }

    Y_UNIT_TEST(ExtractRangesSimpleLimit) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable("olapTable", "olapStore", 1, 1);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2000);
        auto tableClient = kikimr.GetTableClient();
        {
            auto alterQuery = TStringBuilder() <<
                              R"(
                ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        auto selectQuery = TString(R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable`
                WHERE
                    (`timestamp` < CAST(1000100 AS Timestamp) AND `timestamp` > CAST(1000095 AS Timestamp)) OR
                    (`timestamp` <= CAST(1001000 AS Timestamp) AND `timestamp` >= CAST(1000999 AS Timestamp)) OR
                    (`timestamp` > CAST(1002000 AS Timestamp))
                ORDER BY `timestamp`
                LIMIT 1;
        )");

        auto rows = ExecuteScanQuery(tableClient, selectQuery);

        TInstant tsPrev = TInstant::MicroSeconds(1000000);

        std::set<ui64> results = { 1000096 };
        for (const auto& r : rows) {
            TInstant ts = GetTimestamp(r.at("timestamp"));
            UNIT_ASSERT_GE_C(ts, tsPrev, "result is not sorted in ASC order");
            UNIT_ASSERT(results.erase(ts.GetValue()));
            tsPrev = ts;
        }
        UNIT_ASSERT(rows.size() == 1);
    }

    Y_UNIT_TEST(ExtractRanges) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2001);

        auto tableClient = kikimr.GetTableClient();
        auto selectQuery = TString(R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable`
                WHERE
                    (`timestamp` < CAST(1000100 AS Timestamp) AND `timestamp` > CAST(1000095 AS Timestamp)) OR
                    (`timestamp` <= CAST(1001000 AS Timestamp) AND `timestamp` >= CAST(1000999 AS Timestamp)) OR
                    (`timestamp` > CAST(1002000 AS Timestamp))
                ORDER BY `timestamp`
                LIMIT 1000;
        )");

        auto rows = ExecuteScanQuery(tableClient, selectQuery);

        TInstant tsPrev = TInstant::MicroSeconds(1000000);

        std::set<ui64> results = { 1000096, 1000097, 1000098, 1000099, 1000999, 1001000 };
        for (const auto& r : rows) {
            TInstant ts = GetTimestamp(r.at("timestamp"));
            UNIT_ASSERT_GE_C(ts, tsPrev, "result is not sorted in ASC order");
            UNIT_ASSERT_C(results.erase(ts.GetValue()), Sprintf("%d", ts.GetValue()));
            tsPrev = ts;
        }
        UNIT_ASSERT(rows.size() == 6);
    }

    Y_UNIT_TEST(ExtractRangesReverse) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 2000);

        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();
        auto selectQuery = TString(R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable`
                WHERE
                    (`timestamp` < CAST(1000100 AS Timestamp) AND `timestamp` > CAST(1000095 AS Timestamp)) OR
                    (`timestamp` < CAST(1000300 AS Timestamp) AND `timestamp` >= CAST(1000295 AS Timestamp)) OR
                    (`timestamp` <= CAST(1000400 AS Timestamp) AND `timestamp` > CAST(1000395 AS Timestamp)) OR

                    (`timestamp` <= CAST(1000500 AS Timestamp) AND `timestamp` >= CAST(1000495 AS Timestamp)) OR
                    (`timestamp` <= CAST(1000505 AS Timestamp) AND `timestamp` >= CAST(1000499 AS Timestamp)) OR
                    (`timestamp` < CAST(1000510 AS Timestamp) AND `timestamp` >= CAST(1000505 AS Timestamp)) OR

                    (`timestamp` <= CAST(1001000 AS Timestamp) AND `timestamp` >= CAST(1000999 AS Timestamp)) OR
                    (`timestamp` > CAST(1002000 AS Timestamp))
                ORDER BY `timestamp` DESC
                LIMIT 1000;
        )");

        auto rows = ExecuteScanQuery(tableClient, selectQuery);

        TInstant tsPrev = TInstant::MicroSeconds(2000000);
        std::set<ui64> results = { 1000096, 1000097, 1000098, 1000099,
            1000999, 1001000,
            1000295, 1000296, 1000297, 1000298, 1000299,
            1000396, 1000397, 1000398, 1000399, 1000400,
            1000495, 1000496, 1000497, 1000498, 1000499, 1000500, 1000501, 1000502, 1000503, 1000504, 1000505, 1000506, 1000507, 1000508, 1000509 };
        const ui32 expectedCount = results.size();
        for (const auto& r : rows) {
            TInstant ts = GetTimestamp(r.at("timestamp"));
            UNIT_ASSERT_LE_C(ts, tsPrev, "result is not sorted in DESC order");
            UNIT_ASSERT(results.erase(ts.GetValue()));
            tsPrev = ts;
        }
        UNIT_ASSERT(rows.size() == expectedCount);
    }

    Y_UNIT_TEST(PredicateDoNotPushdown) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        constexpr bool logQueries = false;
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 5);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();

        std::vector<TString> testDataNoPush = {
            R"(`level` != NULL)",
            R"(`level` > NULL)",
            R"(`timestamp` >= CAST(3000001U AS Timestamp))",
            R"(`level` = NULL)",
            R"(`level` > NULL)",
            R"(Re2::Match('uid.*')(`uid`))",
        };

        for (const auto& predicate: testDataNoPush) {
            auto pushQuery = BuildQuery(predicate, true);

            if (logQueries) {
                Cerr << "Query: " << pushQuery << Endl;
            }

            auto it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            auto result = CollectStreamResult(it);
            auto ast = result.QueryStats->Getquery_ast();

            UNIT_ASSERT_C(ast.find("KqpOlapFilter") == std::string::npos,
                          TStringBuilder() << "Predicate pushed down. Query: " << pushQuery);
        }
    }

    Y_UNIT_TEST(PredicatePushdownPartial) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        constexpr bool logQueries = false;
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 5);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();

        std::vector<TString> testDataPartialPush = {
            R"(LENGTH(`uid`) > 0 AND `resource_id` = "10001")",
            R"(`resource_id` = "10001" AND `level` > 1 AND LENGTH(`uid`) > 0)",
            R"(`resource_id` >= "10001" AND LENGTH(`uid`) > 0 AND `level` >= 1 AND `level` < 3)",
            R"(LENGTH(`uid`) > 0 AND (`resource_id` >= "10001" OR `level`>= 1 AND `level` <= 3))",
            R"(NOT(`resource_id` = "10001" OR `level` >= 1) AND LENGTH(`uid`) > 0)",
            R"(NOT(`resource_id` = "10001" AND `level` != 1) AND LENGTH(`uid`) > 0)",
            R"(`resource_id` = "10001" AND Unwrap(`level`/1) = `level`)",
            R"(`resource_id` = "10001" AND Unwrap(`level`/1) = `level` AND `level` > 1)",
        };

        for (const auto& predicate: testDataPartialPush) {
            auto normalQuery = BuildQuery(predicate, false);
            auto pushQuery = BuildQuery(predicate, true);

            Cerr << "--- Run normal query ---\n";
            Cerr << normalQuery << Endl;
            auto it = tableClient.StreamExecuteScanQuery(normalQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto goodResult = CollectStreamResult(it);

            Cerr << "--- Run pushed down query ---\n";
            Cerr << pushQuery << Endl;
            it = tableClient.StreamExecuteScanQuery(pushQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto pushResult = CollectStreamResult(it);

            if (logQueries) {
                Cerr << "Query: " << normalQuery << Endl;
                Cerr << "Expected: " << goodResult.ResultSetYson << Endl;
                Cerr << "Received: " << pushResult.ResultSetYson << Endl;
            }

            CompareYson(goodResult.ResultSetYson, pushResult.ResultSetYson);

            it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            auto result = CollectStreamResult(it);
            auto ast = result.QueryStats->Getquery_ast();

            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                          TStringBuilder() << "Predicate not pushed down. Query: " << pushQuery);
            UNIT_ASSERT_C(ast.find("NarrowMap") != std::string::npos,
                          TStringBuilder() << "NarrowMap was removed. Query: " << pushQuery);
        }
    }

    Y_UNIT_TEST(PredicatePushdown_DifferentLvlOfFilters) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 5);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();

        std::vector< std::pair<TString, TString> > secondLvlFilters = {
            { R"(`uid` LIKE "%30000%")", "Filter-TableFullScan" },
            { R"(`uid` NOT LIKE "%30000%")", "Filter-TableFullScan" },
            { R"(`uid` LIKE "uid%")", "Filter-TableFullScan" },
            { R"(`uid` LIKE "%001")", "Filter-TableFullScan" },
            { R"(`uid` LIKE "uid%001")", "Filter-TableFullScan" },
        };
        std::string query = R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                `level` >= 1 AND
        )";

        for (auto filter : secondLvlFilters) {
            auto it = tableClient.StreamExecuteScanQuery(query + filter.first, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            auto result = CollectStreamResult(it);
            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.PlanJson, &plan, true);

            /* FIXME: Does not look like new rbo has the same nodes names.
            auto readNode = FindPlanNodeByKv(plan, "Node Type", filter.second);
            UNIT_ASSERT(readNode.IsDefined());

            auto& operators = readNode.GetMapSafe().at("Operators").GetArraySafe();
            for (auto& op : operators) {
                if (op.GetMapSafe().at("Name") == "TableFullScan") {
                    UNIT_ASSERT(op.GetMapSafe().at("SsaProgram").IsDefined());
                    const auto ssa = op.GetMapSafe().at("SsaProgram").GetStringRobust();
                    UNIT_ASSERT(ssa.Contains(R"("Filter":{)"));
                }
            }
            */
        }
    }

    Y_UNIT_TEST(PredicatePushdown_LikePushedDownForStringType) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TTableWithNullsHelper(kikimr).CreateTableWithNulls();
        WriteTestDataForTableWithNulls(kikimr, "/Root/tableWithNulls");
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();
        auto query = R"(SELECT id, binary_str FROM `/Root/tableWithNulls` WHERE binary_str LIKE "5%")";
        auto it = tableClient.StreamExecuteScanQuery(query, scanSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto result = CollectStreamResult(it);
        auto ast = result.QueryStats->Getquery_ast();
        UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                        TStringBuilder() << "Predicate wasn't pushed down. Query: " << query);
    }

    Y_UNIT_TEST(PredicatePushdown_SimpleAsciiILike) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        // For insert.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        {
            auto tableClient = kikimr.GetTableClient();
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            const auto res = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    str String,
                    u_str Utf8,
                    json JsonDocument,
                    PRIMARY KEY(id)
                )
                WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT(res.IsSuccess());
        }

        auto queryClient = kikimr.GetQueryClient();
        auto session = queryClient.GetSession().GetValueSync().GetSession();
        {
            const auto res = session.ExecuteQuery(R"(
                INSERT INTO `/Root/foo` (id, str, u_str) VALUES
                    (1, "hello", "hello")
            )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues());
        }

        std::vector<TString> predicates = {
            "str ILIKE 'hell%'",
            "str ILIKE 'Hell%'",
            "str ILIKE 'Hello%'",
            "str ILIKE '%lo'",
            "str ILIKE '%Lo'",
            "str ILIKE '%Lo%'",
            "str ILIKE '%eLLo%'",
            "str ILIKE '%HeLLo%'",
            "str ILIKE '%LLL%'",
            "u_str ILIKE 'hell%'",
            "u_str ILIKE 'Hell%'",
            "u_str ILIKE 'Hello%'",
            "u_str ILIKE '%lo'",
            "u_str ILIKE '%Lo'",
            "u_str ILIKE '%Lo%'",
            "u_str ILIKE '%eLLo%'",
            "u_str ILIKE '%HeLLo%'",
            "u_str ILIKE '%LLL%'",
        };

        std::vector<TString> expectedResults = {
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[[1]]",
            "[]",
        };

        UNIT_ASSERT_EQUAL(expectedResults.size(), predicates.size());

        for (ui32 i = 0; i < predicates.size(); ++i) {
            const auto& query = TString(R"(
                PRAGMA OptimizeSimpleILike;
                PRAGMA AnsiLike;
                SELECT id FROM `/Root/foo` WHERE
                )") + predicates[i];
            Cerr
                << "QUERY " << i << Endl
                << query << Endl;

            auto result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            const auto ast = result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast->find("KqpOlapFilter") != std::string::npos, TStringBuilder() << "ILIKE not pushed down. Query: " << query);
            result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), expectedResults[i]);
        }
    }

    Y_UNIT_TEST(PredicatePushdown_Regexp) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        // For insert.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        {
            auto tableClient = kikimr.GetTableClient();
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            const auto res = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    str String,
                    u_str Utf8,
                    PRIMARY KEY(id)
                )
                WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT(res.IsSuccess());
        }

        auto queryClient = kikimr.GetQueryClient();
        auto session = queryClient.GetSession().GetValueSync().GetSession();
        {
            const auto res = session.ExecuteQuery(R"(
                INSERT INTO `/Root/foo` (id, str, u_str) VALUES
                    (1, "foobar", "foobar"),
                    (2, "baz", "baz"),
                    (3, "fooqux", "fooqux"),
                    (4, NULL, NULL)
            )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues());
        }

        std::vector<TString> predicates = {
            "str REGEXP '.*foo.*'",
            "str REGEXP 'foo.ar'",
            "str REGEXP 'nomatch'",
            "u_str REGEXP '.*foo.*'",
            "u_str REGEXP 'foo.ar'",
            "u_str REGEXP 'nomatch'",
        };

        std::vector<TString> expectedResults = {
            "[[1];[3]]",
            "[[1]]",
            "[]",
            "[[1];[3]]",
            "[[1]]",
            "[]",
        };

        UNIT_ASSERT_EQUAL(expectedResults.size(), predicates.size());

        // Pragma ON: REGEXP must be pushed down (KqpOlapFilter present in AST) and produce correct results.
        for (ui32 i = 0; i < predicates.size(); ++i) {
            const auto& query = TString(R"(
                PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
                SELECT id FROM `/Root/foo` WHERE
                )") + predicates[i] + " ORDER BY id";
            Cerr << "QUERY " << i << Endl << query << Endl;

            auto result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            const auto ast = result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast->find("KqpOlapFilter") != std::string::npos,
                TStringBuilder() << "REGEXP not pushed down. Query: " << query);
            result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), expectedResults[i]);
        }

        // Pragma OFF (default): REGEXP must NOT be pushed down, but results must still be correct.
        for (ui32 i = 0; i < predicates.size(); ++i) {
            const auto& query = TString(R"(
                SELECT id FROM `/Root/foo` WHERE
                )") + predicates[i] + " ORDER BY id";

            auto result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            const auto ast = result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast->find("KqpOlapFilter") == std::string::npos,
                TStringBuilder() << "REGEXP unexpectedly pushed down with pragma off. Query: " << query);
            result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), expectedResults[i]);
        }

        // Invalid regex must be ignored (no error), preserving current Re2 semantics, even when pushed down.
        {
            const auto query = R"(
                PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
                SELECT id FROM `/Root/foo` WHERE str REGEXP '(' ORDER BY id;
            )";
            const auto result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                    .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues());
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), "[]");
        }
    }

    Y_UNIT_TEST(PredicatePushdown_MixStrictAndNotStrict) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 5);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();
        auto query = R"(
            SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                `resource_id` = "10001" AND Unwrap(`level`/1) = `level` AND `level` > 1;
        )";

        auto it = tableClient.StreamExecuteScanQuery(query, scanSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto result = CollectStreamResult(it);
        auto ast = result.QueryStats->Getquery_ast();
        UNIT_ASSERT_C(ast.find(R"(('eq '"resource_id")") != std::string::npos,
                          TStringBuilder() << "Subpredicate is not pushed down. Query: " << query);
        UNIT_ASSERT_C(ast.find(R"(('gt '"level")") != std::string::npos,
                          TStringBuilder() << "Subpredicate is not pushed down. Query: " << query);
        //This check is based on an assumpltion, that for pushed down predicates column names are preserved in AST
        //But for non-pushed down predicates column names are (usually) replaced with a label, started with $. It' not a rule, but a heuristic
        //So this check may require a correction when some ast optimization rules are changed
        UNIT_ASSERT_C(ast.find(R"((Unwrap (/ $)") != std::string::npos,
                          TStringBuilder() << "Unsafe subpredicate is pushed down. Query: " << query);

        UNIT_ASSERT_C(ast.find("NarrowMap") != std::string::npos,
                          TStringBuilder() << "NarrowMap was removed. Query: " << query);
    }

    Y_UNIT_TEST(PredicatePushdownWithParametersILike) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        constexpr bool logQueries = true;
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr.GetTestServer()).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 1000);

        auto tableClient = kikimr.GetTableClient();

        auto buildQuery = [](bool pushEnabled) {
            TStringBuilder builder;

            builder << "--!syntax_v1" << Endl;

            if (!pushEnabled) {
                builder << "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";" << Endl;
            }

            builder << R"(
                DECLARE $in_uid AS Utf8;
                DECLARE $in_level AS Int32;

                SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                    uid ILIKE "uid_%" || $in_uid || "%" AND level > $in_level
                ORDER BY `timestamp`;
            )" << Endl;

            return builder;
        };

        auto normalQuery = buildQuery(false);
        auto pushQuery = buildQuery(true);

        auto params = tableClient.GetParamsBuilder()
            .AddParam("$in_uid")
                .Utf8("3000")
                .Build()
            .AddParam("$in_level")
                .Int32(2)
                .Build()
            .Build();

        auto it = tableClient.StreamExecuteScanQuery(normalQuery, params).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto goodResult = CollectStreamResult(it);

        it = tableClient.StreamExecuteScanQuery(pushQuery, params).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto pushResult = CollectStreamResult(it);

        if (logQueries) {
            Cerr << "Query: " << normalQuery << Endl;
            Cerr << "Expected: " << goodResult.ResultSetYson << Endl;
            Cerr << "Received: " << pushResult.ResultSetYson << Endl;
        }

        CompareYson(goodResult.ResultSetYson, pushResult.ResultSetYson);

        it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto result = CollectStreamResult(it);
        auto ast = result.QueryStats->Getquery_ast();

        UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                      TStringBuilder() << "Predicate not pushed down. Query: " << pushQuery);

        NJson::TJsonValue plan, readRange;
        NJson::ReadJsonTree(*result.PlanJson, &plan, true);

        Cerr << result.PlanJson << Endl;

        readRange = FindPlanNodeByKv(plan, "Name", "TableFullScan");
        UNIT_ASSERT(readRange.IsDefined());
    }

    Y_UNIT_TEST(PredicatePushdownWithParameters) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        constexpr bool logQueries = true;
        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr.GetTestServer()).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 1000);

        auto tableClient = kikimr.GetTableClient();

        auto buildQuery = [](bool pushEnabled) {
            TStringBuilder builder;

            builder << "--!syntax_v1" << Endl;

            if (!pushEnabled) {
                builder << "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";" << Endl;
            }

            builder << R"(
                DECLARE $in_uid AS Utf8;
                DECLARE $in_level AS Int32;

                SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                    uid > $in_uid AND level > $in_level
                ORDER BY `timestamp`;
            )" << Endl;

            return builder;
        };

        auto normalQuery = buildQuery(false);
        auto pushQuery = buildQuery(true);

        auto params = tableClient.GetParamsBuilder()
            .AddParam("$in_uid")
                .Utf8("uid_3000980")
                .Build()
            .AddParam("$in_level")
                .Int32(2)
                .Build()
            .Build();

        auto it = tableClient.StreamExecuteScanQuery(normalQuery, params).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto goodResult = CollectStreamResult(it);

        it = tableClient.StreamExecuteScanQuery(pushQuery, params).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto pushResult = CollectStreamResult(it);

        if (logQueries) {
            Cerr << "Query: " << normalQuery << Endl;
            Cerr << "Expected: " << goodResult.ResultSetYson << Endl;
            Cerr << "Received: " << pushResult.ResultSetYson << Endl;
        }

        CompareYson(goodResult.ResultSetYson, pushResult.ResultSetYson);

        it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto result = CollectStreamResult(it);
        auto ast = result.QueryStats->Getquery_ast();

        UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                      TStringBuilder() << "Predicate not pushed down. Query: " << pushQuery);

        NJson::TJsonValue plan, readRange;
        NJson::ReadJsonTree(*result.PlanJson, &plan, true);

        readRange = FindPlanNodeByKv(plan, "Name", "TableFullScan");
        UNIT_ASSERT(readRange.IsDefined());
    }

    Y_UNIT_TEST(PredicatePushdownParameterTypesValidation) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        CreateTableOfAllTypes(kikimr);

        auto tableClient = kikimr.GetTableClient();

        std::map<std::string, TParams> testData = CreateParametersOfAllTypes(tableClient);

        const TString queryTemplate = R"(
            --!syntax_v1
            DECLARE $in_value AS <--TYPE-->;
            SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE <--NAME-->_column > $in_value;
        )";

        for (auto& [type, parameter]: testData) {
            TString query(queryTemplate);
            std::string clearType = type;

            size_t pos = clearType.find('(');

            if (std::string::npos != pos) {
                clearType = clearType.substr(0, pos);
            }

            SubstGlobal(query, "<--TYPE-->", type);
            SubstGlobal(query, "<--NAME-->", clearType);

            TStringBuilder b;

            b << "----------------------------" << Endl;
            b << query << Endl;
            b << "----------------------------" << Endl;

            auto it = tableClient.StreamExecuteScanQuery(query, parameter).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString() << Endl << b);
            auto goodResult = CollectStreamResult(it);

            it = tableClient.StreamExecuteScanQuery(query, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString() << Endl << b);

            auto result = CollectStreamResult(it);
            auto ast = result.QueryStats->Getquery_ast();

            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                          TStringBuilder() << "Predicate not pushed down. Query: " << query);
        }
    }

     // Unit test for https://github.com/ydb-platform/ydb/issues/7967
    Y_UNIT_TEST(PredicatePushdownNulls) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);

        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr.GetTestServer()).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 10);

        auto tableClient = kikimr.GetTableClient();

        TString query = R"(
                SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
                    (case when level > 0
	                    then level
	                    else null
	                end) > 0;
        )";

        auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();
        // Check for successful execution
        auto streamPart = it.ReadNext().GetValueSync();

        UNIT_ASSERT(streamPart.IsSuccess());
    }

    Y_UNIT_TEST(PredicatePushdownRenamedColumns) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 300, true);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableClient = kikimr.GetTableClient();

        const TString renamedSource = R"(
            (SELECT `timestamp` AS ts, `level` AS lvl, `resource_id` AS rid, `uid` AS u
             FROM `/Root/olapStore/olapTable`) AS s
        )";

        const std::vector<TString> predicates = {
            R"(s.lvl IS NOT NULL)",
            R"(s.lvl IS NULL)",
            R"(s.lvl IS NOT NULL AND s.lvl > 2)",
            R"(s.rid < s.u)",
            R"(s.lvl IS NULL OR s.lvl > 3)",
            R"(s.u IS NOT NULL AND (s.rid < s.u OR s.lvl IS NULL))",
        };

        for (const auto& predicate : predicates) {
            auto buildQuery = [&](bool pushEnabled) {
                TStringBuilder qBuilder;
                qBuilder << "PRAGMA Kikimr.OptEnableOlapPushdown = '" << (pushEnabled ? "true" : "false") << "';" << Endl;
                qBuilder << "SELECT s.ts, s.lvl FROM " << renamedSource << " WHERE " << predicate << " ORDER BY s.ts";
                return TString(qBuilder);
            };

            const auto referenceQuery = buildQuery(false);
            auto it = tableClient.StreamExecuteScanQuery(referenceQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), TStringBuilder() << predicate << ": " << it.GetIssues().ToString());
            const auto referenceResult = CollectStreamResult(it);

            const auto pushQuery = buildQuery(true);
            it = tableClient.StreamExecuteScanQuery(pushQuery).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), TStringBuilder() << predicate << ": " << it.GetIssues().ToString());
            const auto pushResult = CollectStreamResult(it);

            CompareYson(referenceResult.ResultSetYson, pushResult.ResultSetYson);

            it = tableClient.StreamExecuteScanQuery(pushQuery, scanSettings).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), TStringBuilder() << predicate << ": " << it.GetIssues().ToString());
            const auto ast = CollectStreamResult(it).QueryStats->Getquery_ast();

            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                          TStringBuilder() << "Predicate not pushed down. Query: " << pushQuery);
        }
    }

    Y_UNIT_TEST(PredicatePushdownCastErrors) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        CreateTableOfAllTypes(kikimr);

        auto tableClient = kikimr.GetTableClient();

        const std::set<std::string> numerics = {"Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float", "Double"};
        const std::set<std::string> datetimes = {"Timestamp","Date","Datetime"};
        const std::map<std::string, std::set<std::string>> exceptions = {
            {"Int8", numerics},
            {"Int16", numerics},
            {"Int32", numerics},
            {"Int64", numerics},
            {"UInt8", numerics},
            {"UInt16", numerics},
            {"UInt32", numerics},
            {"UInt64", numerics},
            {"Float", numerics},
            {"Double", numerics},
            {"String", {"Utf8"}},
            {"Utf8", {"String"}},
            {"Timestamp", datetimes},
            {"Date", datetimes},
            {"Datetime", datetimes}
        };

        std::vector<std::string> allTypes = {
            //"Bool",
            "Int8",
            "Int16",
            "Int32",
            "Int64",
            "UInt8",
            "UInt16",
            "UInt32",
            "UInt64",
            "Double",
            "Float",
            //"Decimal(12,9)",
            "String",
            "Utf8",
            "Timestamp",
            "Date",
            "Datetime",
            //"Interval"
        };

        std::map<std::string, TParams> parameters = CreateParametersOfAllTypes(tableClient);

        const std::vector<std::string> predicates = {
            "<--NAME-->_column > $in_value",
            "<--NAME-->_column = $in_value",
            "$in_value > <--NAME-->_column",
            "$in_value = <--NAME-->_column",
        };

        const TString queryBegin = R"(
            --!syntax_v1
            DECLARE $in_value AS <--TYPE-->;
            SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
        )";

        std::vector<std::string> falsePositive;
        std::vector<std::string> falseNegative;

        for (const auto& predicateTemplate: predicates) {
            for (const auto& type: allTypes) {
                for (const auto& checkType: allTypes) {
                    bool error = true;

                    auto exc = exceptions.find(checkType);

                    if (exc != exceptions.end() && exc->second.contains(type)) {
                        error = false;
                    } else if (type == checkType) {
                        error = false;
                    }

                    std::string clearType = type;

                    size_t pos = clearType.find('(');

                    if (std::string::npos != pos) {
                        clearType = clearType.substr(0, pos);
                    }

                    TString query(queryBegin);
                    TString predicate(predicateTemplate);
                    SubstGlobal(query, "<--TYPE-->", checkType);
                    SubstGlobal(predicate, "<--NAME-->", clearType);

                    auto parameter = parameters.find(checkType);

                    UNIT_ASSERT_C(parameter != parameters.end(), "No type " << checkType << " in parameters");

                    Cerr << "Test query:\n" << query + predicate << Endl;

                    auto it = tableClient.StreamExecuteScanQuery(query + predicate, parameter->second).GetValueSync();
                    // Check for successful execution
                    auto streamPart = it.ReadNext().GetValueSync();

                    bool pushdown;

                    if (streamPart.IsSuccess()) {
                        it = tableClient.StreamExecuteScanQuery(
                            query + predicate, parameter->second, scanSettings
                        ).GetValueSync();

                        auto result = CollectStreamResult(it);
                        auto ast = result.QueryStats->Getquery_ast();

                        pushdown = ast.find("KqpOlapFilter") != std::string::npos;
                    } else {
                        // Error means that predicate not pushed down
                        pushdown = false;
                    }

                    if (error && pushdown) {
                        falsePositive.emplace_back(
                            TStringBuilder() << type << " vs " << checkType << " at " << predicate
                        );
                        continue;
                    }

                    if (!error && !pushdown) {
                        falseNegative.emplace_back(
                            TStringBuilder() << type << " vs " << checkType << " at " << predicate
                        );
                    }
                }
            }
        }

        TStringBuilder b;
        b << "Errors found:" << Endl;
        b << "------------------------------------------------" << Endl;
        b << "False positive" << Endl;

        for (const auto& txt: falsePositive) {
            b << txt << Endl;
        }

        b << "False negative" << Endl;
        for (const auto& txt: falseNegative) {
            b << txt << Endl;
        }

        b << "------------------------------------------------" << Endl;
        UNIT_ASSERT_C(falsePositive.empty() && falseNegative.empty(), b);
    }

    void RunBlockChannelTest(auto blockChannelsMode) {
        auto CountSubstr = [](const TString& str, const TString& sub) -> ui64 {
            ui64 count = 0;
            for (auto pos = str.find(sub); pos != TString::npos; pos = str.find(sub, pos + sub.size())) {
                ++count;
            }
            return count;
        };

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetBlockChannelsMode(blockChannelsMode);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableSpillingNodes("None");
        settings.AppConfig.MutableTableServiceConfig()->SetDefaultHashShuffleFuncType(NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V2);
        settings.AppConfig.MutableTableServiceConfig()->SetDqHashOperatorsUseBlocks(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        {
            const TString query = R"(
                CREATE TABLE `/Root/ColumnShard` (
                    a Uint64 NOT NULL,
                    b Int32,
                    c Int64,
                    PRIMARY KEY (a)
                )
                PARTITION BY HASH(a)
                WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto client = kikimr.GetQueryClient();
        // Inserts are not supported in new rbo.
        /*
        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/ColumnShard` (a, b, c) VALUES
                    (1u, 1, 5),
                    (2u, 2, 5),
                    (3u, 2, 0),
                    (4u, 2, 5);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT(prepareResult.IsSuccess());;
        }
        */

        {
            NYdb::NQuery::TExecuteQuerySettings scanSettings;
            scanSettings.ExecMode(NYdb::NQuery::EExecMode::Explain);
            auto it = client.StreamExecuteQuery(R"(
                PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";

                SELECT
                    b, COUNT(*), SUM(a)
                FROM `/Root/ColumnShard`
                WHERE c = 5
                GROUP BY b
                ORDER BY b;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), scanSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            auto plan = CollectStreamResult(it);

            switch (blockChannelsMode) {
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_SCALAR:
                    // Aggregation runs on blocks, but channels stay scalar: each stage converts back before its output.
                    UNIT_ASSERT_EQUAL_C(CountSubstr(plan.QueryStats->Getquery_ast(), "(return (WideFromBlocks"), 2, plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_C(plan.QueryStats->Getquery_ast().Contains("(WideToBlocks"), plan.QueryStats->Getquery_ast());
                    break;
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO:
                    UNIT_ASSERT_C(plan.QueryStats->Getquery_ast().Contains("(WideFromBlocks"), plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_C(!plan.QueryStats->Getquery_ast().Contains("WideToBlocks"), plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_EQUAL_C(plan.QueryStats->Getquery_ast().find("WideFromBlocks"), plan.QueryStats->Getquery_ast().rfind("WideFromBlocks"), plan.QueryStats->Getquery_ast());
                    break;
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE:
                    UNIT_ASSERT_C(plan.QueryStats->Getquery_ast().Contains("(WideSortBlocks"), plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_C(plan.QueryStats->Getquery_ast().Contains("(ToFlow (WideFromBlocks"), plan.QueryStats->Getquery_ast());
                    break;
            }
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT
                    b, COUNT(*), SUM(a)
                FROM `/Root/ColumnShard`
                WHERE c = 5
                GROUP BY b
                ORDER BY b;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            //CompareYson(output, R"([[[1];1u;1u];[[2];2u;6u]])");
        }

        {
            const TString query = R"(
                CREATE TABLE `/Root/ColumnIsHard` (
                    a Uint64 NOT NULL,
                    b Int32,
                    c Int64,
                    PRIMARY KEY (a)
                )
                PARTITION BY HASH(a)
                WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            )";

            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        // Inserts are not support in new rbo.
        /*
        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/ColumnIsHard` (a, b, c) VALUES
                    (1u, 1, 5),
                    (2u, 2, 5),
                    (3u, 2, 0),
                    (4u, 2, 5);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT(prepareResult.IsSuccess());
        }
        */

        {
            NYdb::NQuery::TExecuteQuerySettings scanSettings;
            scanSettings.ExecMode(NYdb::NQuery::EExecMode::Explain);
            auto it = client.StreamExecuteQuery(R"(
                PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";
                PRAGMA ydb.UseBlockHashJoin = "false";
                PRAGMA ydb.OptimizerHints =
                '
                    JoinType(T1 T2 Shuffle)
                ';

                SELECT T1.a, T2.b
                    FROM (SELECT Just(a) as a FROM `/Root/ColumnShard`) as T1
                    LEFT JOIN `/Root/ColumnIsHard` as T2
                    ON T1.a = T2.a
                ;

            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), scanSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            auto plan = CollectStreamResult(it);

            switch (blockChannelsMode) {
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_SCALAR:
                    // TODO: implement checks?
                    break;
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO:
                    UNIT_ASSERT_C(plan.QueryStats->Getquery_ast().Contains("(GraceJoinCore (ToFlow (WideFromBlocks"), plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_EQUAL_C(CountSubstr(plan.QueryStats->Getquery_ast(), "(ToFlow (WideFromBlocks"), 2, plan.QueryStats->Getquery_ast());
                    UNIT_ASSERT_C(!plan.QueryStats->Getquery_ast().Contains("WideToBlocks"), plan.QueryStats->Getquery_ast());
                    break;
                case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE:
                    // TODO: implement checks?
                    break;
            }
        }
    }

    Y_UNIT_TEST(BlockChannelScalar) {
        RunBlockChannelTest(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_SCALAR);
    }

    Y_UNIT_TEST(BlockChannelAuto) {
        RunBlockChannelTest(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO);
    }

    Y_UNIT_TEST(BlockChannelForce) {
        RunBlockChannelTest(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE);
    }

    Y_UNIT_TEST(DisableBlockExecutionPerQuery) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto client = kikimr.GetQueryClient();

        {
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 10, 1'000'000, 10);
        }

        const TString query = R"(
            PRAGMA ydb.DisableBlockExecution;

            SELECT timestamp, resource_id, uid, level
            FROM `/Root/olapStore/olapTable`
            WHERE level >= 1
            ORDER BY level, resource_id
            LIMIT 5
        )";

        {
            auto res = StreamExplainQuery(
                TStringBuilder() << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = \"true\";\n" << query,
                client);
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

            auto plan = CollectStreamResult(res);
            Cerr << plan.QueryStats->query_ast() << Endl;

            UNIT_ASSERT_C(!plan.QueryStats->query_ast().Contains("BlockAsStruct"), plan.QueryStats->Getquery_ast());
        }

        {
            auto it = client.StreamExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(StreamResultToYson(it), R"([
                [1000001u;["11"];"uid_1000001";[1]];
                [1000006u;["16"];"uid_1000006";[1]];
                [1000002u;["12"];"uid_1000002";[2]];
                [1000007u;["17"];"uid_1000007";[2]];
                [1000003u;["13"];"uid_1000003";[3]]
            ])");
        }
    }

    Y_UNIT_TEST(SimpleCountNoFilter) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();

        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            const std::vector<std::string> queries = {
                R"(
                    SELECT count(level)
                    FROM `/Root/olapStore/olapTable`;
                )",
                R"(
                    SELECT sum(level)
                    FROM `/Root/olapStore/olapTable`;
                )",
                R"(
                    SELECT avg(level)
                    FROM `/Root/olapStore/olapTable`;
                )",
                R"(
                    SELECT min(level)
                    FROM `/Root/olapStore/olapTable`;
                )",
                R"(
                    SELECT max(level)
                    FROM `/Root/olapStore/olapTable`;
                )",
                R"(
                    SELECT count(*)
                    FROM `/Root/olapStore/olapTable`;
                )",
            };

            const std::vector<TString> results = {
                R"([[200u]])",
                R"([[[400]]])",
                R"([[[2.]]])",
                R"([[[0]]])",
                R"([[[4]]])",
                R"([[300u]])",
            };

            for (ui32 i = 0; i < queries.size(); ++i) {
                auto it = client.StreamExecuteScanQuery(queries[i]).GetValueSync();

                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                TString result = StreamResultToYson(it);
                //Cout << result << Endl;
                CompareYson(results[i], result);
            }
        }
    }

    Y_UNIT_TEST(CountWhereColumnIsNull) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(false);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();

        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT COUNT(*), COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level IS NULL
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson("[[100u;0u]]", result);
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT COUNT(*), COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level IS NULL AND uid IS NOT NULL
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson("[[100u;0u]]", result);
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT COUNT(*), COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level IS NULL
                GROUP BY level
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson("[[100u;0u]]", result);
        }
    }

    Y_UNIT_TEST(SimpleCount) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);

        TLocalHelper(kikimr).CreateTestOlapTable();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();

        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE StartsWith(uid, "uid_")
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson("[[200u]]", result);
        }
    }

    // Runs a query with aggregate pushdown and compares its result with the aggregation in compute.
    void CheckAggregatePushdown(NYdb::NTable::TTableClient& client, const TString& query, bool expectPushdown) {
        const TString pushdownQuery = TStringBuilder() << R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";)" << Endl << query;

        TStreamExecScanQuerySettings explainSettings;
        explainSettings.Explain(true);
        auto explain = client.StreamExecuteScanQuery(pushdownQuery, explainSettings).GetValueSync();
        UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
        const auto explainResult = CollectStreamResult(explain);
        const auto ast = explainResult.QueryStats->Getquery_ast();
        UNIT_ASSERT_VALUES_EQUAL_C(ast.find("TKqpOlapAgg") != std::string::npos, expectPushdown,
                                   TStringBuilder() << "Query: " << query << Endl << "Plan: " << explainResult.PlanJson.GetOrElse("") << Endl
                                                    << "Ast: " << ast);

        auto expected = client.StreamExecuteScanQuery(query).GetValueSync();
        UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
        auto actual = client.StreamExecuteScanQuery(pushdownQuery).GetValueSync();
        UNIT_ASSERT_C(actual.IsSuccess(), actual.GetIssues().ToString());
        CompareYson(StreamResultToYson(expected), StreamResultToYson(actual));
    }

    Y_UNIT_TEST(AggregatePushdownNumericStates) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/numeric_aggregates` (
                k Uint64 NOT NULL,
                group_key Uint64 NOT NULL,
                unsigned_value Uint64 NOT NULL,
                signed_value Int64 NOT NULL,
                float_value Float NOT NULL,
                large_float Float NOT NULL,
                double_value Double NOT NULL,
                optional_unsigned Uint64,
                optional_signed Int64,
                optional_float Float,
                PRIMARY KEY (k)
            )
            PARTITION BY HASH(k)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1)
        )").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        TValueBuilder rows;
        rows.BeginList();
        for (ui64 i = 0; i < 4; ++i) {
            // These integers overflow an integer SUM within a single shard.
            const ui64 unsignedValue = (ui64(1) << 63) + i;
            const i64 signedValue = i64(1) << 62;
            rows.AddListItem().BeginStruct()
                .AddMember("k").Uint64(i)
                .AddMember("group_key").Uint64(i / 2)
                .AddMember("unsigned_value").Uint64(unsignedValue)
                .AddMember("signed_value").Int64(signedValue)
                .AddMember("float_value").Float(1.5f)
                .AddMember("large_float").Float(3e38f)
                .AddMember("double_value").Double(2.5);
            if (i < 2) {
                rows.AddMember("optional_unsigned").BeginOptional().Uint64(unsignedValue).EndOptional()
                    .AddMember("optional_signed").BeginOptional().Int64(signedValue).EndOptional()
                    .AddMember("optional_float").BeginOptional().Float(1.5f).EndOptional();
            } else {
                rows.AddMember("optional_unsigned").EmptyOptional(EPrimitiveType::Uint64)
                    .AddMember("optional_signed").EmptyOptional(EPrimitiveType::Int64)
                    .AddMember("optional_float").EmptyOptional(EPrimitiveType::Float);
            }
            rows.EndStruct();
        }
        rows.EndList();
        auto written = client.BulkUpsert("/Root/numeric_aggregates", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());

        const TString averages = R"(
            SELECT AVG(unsigned_value), AVG(signed_value), AVG(float_value), AVG(large_float), AVG(double_value),
                   AVG(optional_unsigned), AVG(optional_signed), AVG(optional_float),
                   SUM(unsigned_value), MIN(unsigned_value), COUNT(optional_unsigned)
            FROM `/Root/numeric_aggregates`
        )";
        for (const auto& suffix : {"", " GROUP BY group_key ORDER BY COUNT(optional_unsigned)",
                                   " WHERE group_key = 0", " WHERE group_key = 1", " WHERE group_key = 100"}) {
            CheckAggregatePushdown(client, averages + suffix, true);
        }

        // As in the old optimizer, column shards compute a Float sum without keys. With keys, they return it as Double,
        // which compute reads as Float, so keep it in compute, with the aggregates next to it.
        for (const auto& fields : {"SUM(float_value)", "SUM(optional_float)", "SUM(float_value), AVG(unsigned_value)"}) {
            const TString query = TStringBuilder() << "SELECT " << fields
                << ", COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates`";
            CheckAggregatePushdown(client, query, true);
            CheckAggregatePushdown(client, query + " GROUP BY group_key ORDER BY cnt", false);
        }

        // As in the old optimizer, column shards compute MIN and MAX of floating-point values. They ignore NaN, which
        // compute orders above every other value; the data here has none.
        for (const auto& fields : {"MIN(float_value)", "MAX(double_value)", "MIN(optional_float), MAX(optional_float)",
                                   "MAX(double_value), AVG(unsigned_value)"}) {
            const TString query = TStringBuilder() << "SELECT " << fields
                << ", COUNT(optional_unsigned) AS cnt FROM `/Root/numeric_aggregates`";
            CheckAggregatePushdown(client, query, true);
            CheckAggregatePushdown(client, query + " GROUP BY group_key ORDER BY cnt", true);
        }
    }

    Y_UNIT_TEST(AggregatePushdown) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT COUNT(*), COUNT(level), SUM(level), AVG(level), MIN(level), MAX(level)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[300u;200u;[400];[2.];[0];[4]]])", StreamResultToYson(it));
        }

        const std::vector<TString> queries = {
            R"(
                SELECT COUNT(*) FROM `/Root/olapStore/olapTable`
            )",
            R"(
                SELECT COUNT(level), SUM(level), MIN(level), MAX(level), AVG(level)
                FROM `/Root/olapStore/olapTable`
            )",
            R"(
                SELECT SUM(new_column1), AVG(new_column1), MIN(uid), MAX(`timestamp`), COUNT(resource_id), SOME(level)
                FROM `/Root/olapStore/olapTable`
                WHERE uid = "uid_1000007"
            )",
            R"(
                SELECT COUNT(*), SUM(level), AVG(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level > 1
            )",
            R"(
                SELECT COUNT(*), COUNT(level), SUM(level), AVG(level), MIN(`timestamp`), MAX(uid)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 100
            )",
            R"(
                SELECT COUNT(*), SUM(new_column1), AVG(level) AS avg_level, MIN(uid)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY avg_level
            )",
            R"(
                SELECT SOME(level) AS some_level, COUNT(level)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY some_level
            )",
            R"(
                SELECT MAX(level) AS max_level, COUNT(*) AS cnt
                FROM `/Root/olapStore/olapTable`
                WHERE level < 3
                GROUP BY resource_id
                ORDER BY max_level, cnt
                LIMIT 5
            )",
        };

        for (const auto& query : queries) {
            CheckAggregatePushdown(client, query, true);
        }
    }

    Y_UNIT_TEST(AggregateNoPushdown) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        // Disabled by default.
        {
            TStreamExecScanQuerySettings explainSettings;
            explainSettings.Explain(true);
            auto explain = client.StreamExecuteScanQuery(R"(
                SELECT COUNT(*), SUM(level) FROM `/Root/olapStore/olapTable`
            )", explainSettings).GetValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
            const auto ast = CollectStreamResult(explain).QueryStats->Getquery_ast();
            UNIT_ASSERT_C(ast.find("TKqpOlapAgg") == std::string::npos, ast);
        }

        const std::vector<TString> queries = {
            // Column shards aggregate columns, not expressions.
            R"(
                SELECT SUM(level + 1) FROM `/Root/olapStore/olapTable`
            )",
            R"(
                PRAGMA YqlSelectAllowUnnamedGroupByExpr;
                SELECT COUNT(*) AS cnt
                FROM `/Root/olapStore/olapTable`
                GROUP BY level + 1
                ORDER BY cnt
            )",
            R"(
                SELECT COUNT(DISTINCT level) FROM `/Root/olapStore/olapTable`
            )",
            R"(
                SELECT DISTINCT level FROM `/Root/olapStore/olapTable` ORDER BY level
            )",
            // A filter the column shards cannot evaluate stays between the read and the aggregate.
            R"(
                SELECT COUNT(*)
                FROM `/Root/olapStore/olapTable`
                WHERE Re2::Match('uid.*')(uid)
            )",
        };

        for (const auto& query : queries) {
            CheckAggregatePushdown(client, query, false);
        }
    }

    Y_UNIT_TEST(AggregatePushdownNoScalarApply) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableOlapScalarApply(false);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);

        auto client = kikimr.GetTableClient();

        // Without scalar apply the read program cannot cast the input of AVG(Int32) to Double. As in the old
        // optimizer, column shards sum the stored type and compute converts the sum.
        CheckAggregatePushdown(client, "SELECT AVG(level) FROM `/Root/olapStore/olapTable`", true);
        CheckAggregatePushdown(client, "SELECT AVG(level), SUM(level), COUNT(*) FROM `/Root/olapStore/olapTable`", true);
        CheckAggregatePushdown(client, "SELECT COUNT(*), SUM(level), MIN(level) FROM `/Root/olapStore/olapTable`", true);

        // Without the cast, AVG sums the Float column itself. With keys, column shards return that sum as Double, which
        // compute reads as Float, so keep it in compute.
        {
            auto session = client.CreateSession().GetValueSync().GetSession();
            const auto created = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/floats` (
                    id Uint64 NOT NULL, k Uint64, f Float,
                    PRIMARY KEY (id)
                ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )").GetValueSync();
            UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (ui64 id = 0; id < 10; ++id) {
                rows.AddListItem().BeginStruct().AddMember("id").Uint64(id).AddMember("k").OptionalUint64(id % 2)
                    .AddMember("f").OptionalFloat(1.5f * id).EndStruct();
            }
            rows.EndList();
            const auto written = client.BulkUpsert("/Root/floats", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        }
        CheckAggregatePushdown(client, "SELECT AVG(f) FROM `/Root/floats`", true);
        CheckAggregatePushdown(client, "SELECT k, AVG(f) AS a FROM `/Root/floats` GROUP BY k ORDER BY k", false);
    }

    Y_UNIT_TEST(DoubleOutOfRangeInJson) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false).SetColumnShardDoubleOutOfRangeHandling(
            NKikimrConfig::TColumnShardConfig_EJsonDoubleOutOfRangeHandlingPolicy_CAST_TO_INFINITY);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto result = kikimr.GetQueryClient()
                              .ExecuteQuery(R"(
                CREATE TABLE `/Root/olapTable` (
                    k Uint32 NOT NULL,
                    v JsonDocument NOT NULL,
                    PRIMARY KEY (k)
                )
                WITH (
                    STORE = COLUMN,
                    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4
                )
            )",
                                  NQuery::TTxControl::NoTx())
                              .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            TValueBuilder rowsBuilder;
            rowsBuilder.BeginList();
            for (ui32 i = 0; i < 10; ++i) {
                rowsBuilder.AddListItem().BeginStruct().AddMember("k").Uint32(i * 4 + 0).AddMember("v").JsonDocument("-1.797693135e+308").EndStruct();
                rowsBuilder.AddListItem().BeginStruct().AddMember("k").Uint32(i * 4 + 1).AddMember("v").JsonDocument("1.797693135e+308").EndStruct();
                rowsBuilder.AddListItem().BeginStruct().AddMember("k").Uint32(i * 4 + 2).AddMember("v").JsonDocument("1e1000000000000").EndStruct();
                rowsBuilder.AddListItem().BeginStruct().AddMember("k").Uint32(i * 4 + 3).AddMember("v").JsonDocument("-1e1000000000000").EndStruct();
            }
            rowsBuilder.EndList();
            auto result = client.BulkUpsert("/Root/olapTable", rowsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        }

        {
            auto it = client.StreamExecuteScanQuery("SELECT * FROM `/Root/olapTable` WHERE k < 4 ORDER BY k").ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[0u;"\"-inf\""];[1u;"\"inf\""];[2u;"\"inf\""];[3u;"\"-inf\""]])");
        }
    }

    Y_UNIT_TEST(SimpleRequestHasProjections) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 20);
        auto client = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT 1
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);

            CompareYson(result, R"([[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1];[1]])");
        }

        {
            auto it = client.StreamExecuteScanQuery(R"(
                SELECT count(*)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);

            CompareYson(result, R"([[20u]])");
        }
    }

    Y_UNIT_TEST(PushdownFilterKnownIssuies) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session2 = result.GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Uint64 NOT NULL,
                b Uint32 NOT NULL,
                c Timestamp NOT NULL,
                d Utf8,
                primary key(a)
            )
            PARTITION BY HASH(a)
            WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT(res.IsSuccess());

        std::vector<TString> queries = {
            R"(
                $some_time = Timestamp("2000-01-10T08:00:00.000000Z");
                SELECT
                    *
                FROM
                    `/Root/t1`
                WHERE
                    (cast(c as Timestamp?) > $some_time)
            )",
            R"(
                $some_time = Timestamp("2000-01-10T08:00:00.000000Z");
                SELECT
                    *
                FROM
                    `/Root/t1`
                WHERE
                    (just(c) > $some_time)
            )",
            /* Bug in RBO type ann with sublink.
            R"(
                $sub = (select distinct (b) from `/Root/t1` where b > 10);

                select count(*) from `/Root/t1` as t1
                where t1.b = $sub;
            )",
            */
            /* Unsupported in YqlSelect group by alias.
            R"(
                select a, res, count(*) as cnt
                from `/Root/t1`
                where (b % 128) == 0
                group by a, cast(bitcast(Digest::IntHash64(a) as UInt32)/((Math::Pow(2, 32)/240) + 1) as UInt32) as res
                order by cnt desc;
            )",
            */
            R"(
                SELECT
                    d,
                FROM
                    `/Root/t1` as t1
                WHERE
                    t1.d is not distinct from "some_str";
            )",
        };

        for (ui32 i = 0; i < queries.size(); ++i) {
            const auto query = queries[i];
            Cout << query << Endl;
            auto result =
                session2
                    .ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos, TStringBuilder() << "Olap filter not pushed down. Query: " << query);

            result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    // This test triggers "heap-use-after-free" error if we call `PeepholeOptimizeNode()`
    // on expression with `free args`.
    Y_UNIT_TEST(OlapFilterPeephole) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        TKikimrRunner kikimr(settings);

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/test` (
                D Utf8 not null,
                S Utf8 not null,
                V Utf8,
            PRIMARY KEY (D, S)
        ) WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT(res.IsSuccess());

        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session2 = result.GetSession();
        std::string query =
        R"(SELECT DISTINCT `t1`.`S` AS `result` FROM
           (SELECT D, S, V FROM `/Root/test`) AS `t1` WHERE
            Unicode::ReplaceAll(CAST(`t1`.`V` AS UTF8),
                                coalesce(CAST(Unicode::Substring(CAST(`t1`.`V` AS UTF8),
                                Unicode::GetLength(CAST(`t1`.`V` AS UTF8)) - 8) AS UTF8), ''),
            coalesce(CAST('' AS UTF8), '')) IN ('m') AND
            CASE WHEN String::Contains(`t1`.`D`, 'l') THEN 'c'
                 WHEN String::Contains(`t1`.`D`, 's') THEN 's'
                 WHEN String::Contains(`t1`.`D`, 'r') THEN 'r'
                 ELSE 'o'
            END IN ('c');
        )";

         auto resultQuery =
              session2
                  .ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                                NYdb::NQuery::TExecuteQuerySettings().ExecMode(
                                    NQuery::EExecMode::Explain))
                  .ExtractValueSync();
          UNIT_ASSERT_VALUES_EQUAL(resultQuery.GetStatus(), EStatus::SUCCESS);
          auto ast = *resultQuery.GetStats()->GetAst();
          // Filter not pushed because map before filter.
          /*
          UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos,
                      TStringBuilder() << "Predicate not pushed down. Query: " << query);
          */
   }

    Y_UNIT_TEST(DisableBlocksOnColumnsLimit) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);

        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false);
        // Columns limit 2 for tests.
        settings.AppConfig.MutableTableServiceConfig()->SetDisableOlapBlocksOnColumnsLimit(2);
        TKikimrRunner kikimr(settings);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session2 = result.GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Uint32 NOT NULL,
                b Uint32 NOT NULL,
                c Uint32,
                primary key(a)
            )
            PARTITION BY HASH(a)
            WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT(res.IsSuccess());

        std::vector<TString> queries = {
            R"(
                select * from `/Root/t1` as t1 where t1.b > 10 limit 1;
            )",
            R"(
                select b, c, a from `/Root/t1` as t1 where t1.b > 10 limit 1;
            )",
            R"(
                select c, b from `/Root/t1` as t1 where t1.b > 10 limit 1;
            )",
        };

        for (ui32 i = 0; i < queries.size(); ++i) {
            const auto query = queries[i];
            const TString explainQuery = TStringBuilder()
                << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = \"true\";\n" << query;
            auto result =
                session2
                    .ExecuteQuery(explainQuery, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("BlockAsStruct") == std::string::npos, TStringBuilder() << "Blocks not disabled. Query: " << query);

            result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            return;
        }

        queries = {
            R"(
                select a from `/Root/t1` as t1 where t1.b > 10 limit 1;
            )",
            R"(
                select * from `/Root/t1` as t1 where t1.b > 10;
            )",
        };

        for (ui32 i = 0; i < queries.size(); ++i) {
            const auto query = queries[i];
            const TString explainQuery = TStringBuilder()
                << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = \"true\";\n" << query;
            auto result =
                session2
                    .ExecuteQuery(explainQuery, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("BlockAsStruct") != std::string::npos, TStringBuilder() << "Disabled blocks. Query: " << query);

            result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    TString BuildSchema(ui32 columnCount) {
        static constexpr std::array<const char*, 54> baseColumnNames = {
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
            "aa", "ab", "ac", "ad", "ae", "af", "ag", "ah", "ai", "aj", "ak", "al", "am", "an", "ao", "ap", "aq", "ar",
            "as", "at", "au", "av", "aw", "ax", "ay", "az", "ba", "bb",
        };
        UNIT_ASSERT_C(columnCount >= baseColumnNames.size(), "schema must contain all base columns");

        TStringBuilder schema;
        schema << "CREATE TABLE `/Root/t1` (\n";
        for (ui32 index = 0; index < columnCount; ++index) {
            const TString columnName = index < baseColumnNames.size()
                ? TString(baseColumnNames[index])
                : TString(TStringBuilder() << "column_" << index);
            schema << "`" << columnName << "` ";
            if (index == 0) {
                schema << "Timestamp NOT NULL";
            } else if (index < 3) {
                schema << "Utf8 NOT NULL";
            } else {
                schema << "Utf8";
            }
            schema << ",\n";
        }
        schema << "PRIMARY KEY (`a`, `b`, `c`)\n"
               << ") WITH (STORE = COLUMN);";
        return schema;
    }

    const std::vector<std::pair<ui32, TString>>& GetQueries() {
        // The source corpus contains the same query in files 12, 13, and 14, so it is
        // compiled once here under its first id.
        static const std::vector<std::pair<ui32, TString>> queries = {
            {1, R"(
                SELECT `a`, `c`,
                    `av`, `ax`,
                    `aw`, `bb`, `ba`,
                    `ay`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value01"
                    AND bb = "value02"
                    AND az = "value03"
                LIMIT 10;
            )"},
            {2, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`,
                    `s`, `t`,
                    `v`, `w`, `y`,
                    `aa`, `aq`, `ar`,
                    `as`, `au`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND c = "value04"
                    AND af = "value05"
                    AND b = "value06"
                    AND `o` = "value07"
                    AND `q` = "value08"
                LIMIT 10;
            )"},
            {3, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`,
                    `s`, `t`,
                    `v`, `w`, `y`,
                    `aa`, `aq`, `ar`,
                    `as`, `au`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value05"
                    AND j = "value09"
                    AND b = "value10"
                    AND `o` = "value11"
                    AND `q` = "value07"
                LIMIT 10;
            )"},
            {4, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value05"
                    AND `l` = "value12"
                LIMIT 10;
            )"},
            {5, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `at`, `o`, `p`, `q`,
                    `w`, `z`, `r`,
                    `u`, `ao`,
                    `an`, `ap`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value13"
                    AND b = "value06"
                    AND `o` = "value07"
                    AND `p` = "value07"
                    AND `q` = "value08"
                LIMIT 10;
            )"},
            {6, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `ag`, `ah`, `ai`,
                    `aj`, `ak`, `al`,
                    `am`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value14"
                    AND `q` = "value08"
                LIMIT 10;
            )"},
            {7, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value05"
                    AND `o` = "value08"
                    AND `c` = "value15"
                LIMIT 10;
            )"},
            {8, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `m`, `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value16"
                    AND `o` = "value08"
                LIMIT 10;
            )"},
            {9, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value05"
                    AND `n` = "value17"
                LIMIT 10;
            )"},
            {10, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value05"
                    AND `ae` = "value05"
                LIMIT 10;
            )"},
            {11, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value19"
                LIMIT 10;
            )"},
            {12, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value19"
                    AND `x` = "value20"
                LIMIT 10;
            )"},
            {15, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value19"
                    AND `x` = "value20"
                    AND (`at` = "value21" OR `au` = "value21")
                LIMIT 10;
            )"},
            {16, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value10"
                    AND (`at` = "value21" OR `au` = "value21")
                    AND `o` = "value11"
                LIMIT 10;
            )"},
            {17, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value10"
                    AND (`at` = "value21" OR `au` = "value21")
                    AND `o` = "value11"
                    AND `g` REGEXP "/value22/.*"
                LIMIT 10;
            )"},
            {18, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value10"
                    AND (`at` = "value21" OR `au` = "value21")
                    AND `o` = "value11"
                    AND `g` REGEXP "/value22/.*"
                    AND `g` REGEXP ".*value23.*"
                LIMIT 10;
            )"},
            {19, R"(
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `y`, `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND (`i` = "value18.example"
                        OR `ac` LIKE "%value18.example%")
                    AND `b` = "value10"
                    AND (`at` = "value21" OR `au` = "value21")
                    AND `o` = "value07"
                    AND `y` REGEXP ".*/value24$"
                LIMIT 10;
            )"},
            {20, R"(
                $start_time = CurrentUtcDatetime() - Interval("P1D");
                $end_time = CurrentUtcDatetime();

                SELECT count(*) AS cnt, d, k
                FROM `/Root/t1`
                WHERE a >= $start_time AND a <= $end_time
                    AND c = "value25"
                GROUP BY d, k
                ORDER BY cnt DESC;
            )"},
            {21, R"(
                $start_time = CurrentUtcDatetime() - Interval("P1D");
                $end_time = CurrentUtcDatetime();

                SELECT count(*) AS cnt, d, k
                FROM `/Root/t1`
                WHERE a >= $start_time AND a <= $end_time
                    AND c = "value25"
                GROUP BY d, k
                ORDER BY cnt DESC;
            )"},
            {22, R"(
                SELECT c, i, `au`
                FROM `/Root/t1`
                WHERE 1 = 1
                    AND a BETWEEN CurrentUtcDatetime() - Interval("P1D") AND CurrentUtcDatetime()
                    AND `au` IS DISTINCT FROM NULL
                    AND i IS DISTINCT FROM NULL
                LIMIT 100;
            )"},
            // The Geobase module used by the source query is not linked into this UT;
            // keep its projection/subquery/filter shape with a local expression for isp.
            {23, R"(
                $input = SELECT
                    a,
                    CAST(`ad` AS String) AS r_a,
                    e,
                    f,
                    COALESCE(CAST(`ad` AS String), "value26") AS isp
                FROM `/Root/t1`
                WHERE a BETWEEN CurrentUtcDatetime() - Interval("P1D") AND CurrentUtcDatetime();

                SELECT * FROM $input
                WHERE isp IN ("value27", "value28", "value29", "value30")
                LIMIT 10;
            )"},
        };
        return queries;
    }

    Y_UNIT_TEST(OlapPerfQueries) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();

        const TString schema = BuildSchema(54);
        const auto schemeResult = tableSession.ExecuteSchemeQuery(schema).GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        const TInstant dataTime = TInstant::Now() - TDuration::Hours(1);
        const std::vector<TString> optionalColumns = {
            "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
            "aa", "ab", "ac", "ad", "ae", "af", "ag", "ah", "ai", "aj", "ak", "al", "am", "an", "ao", "ap", "aq", "ar",
            "as", "at", "au", "av", "aw", "ax", "ay", "az", "ba", "bb",
        };

        struct TSeedRow {
            TString B;
            TString C;
            std::map<TString, TString> Values;
        };
        const std::vector<TSeedRow> seedRows = {
            {"key01", "key01", {{"af", "value01"}, {"bb", "value02"}, {"az", "value03"}}},
            {"value06", "value04", {{"af", "value05"}, {"o", "value07"}, {"q", "value08"}}},
            {"value10", "key03", {{"af", "value05"}, {"j", "value09"}, {"o", "value11"}, {"q", "value07"}}},
            {"key04", "key04", {{"af", "value05"}, {"l", "value12"}, {"n", "value17"}, {"ae", "value05"}}},
            {"value06", "key05", {{"af", "value13"}, {"o", "value07"}, {"p", "value07"}, {"q", "value08"}}},
            {"key06", "key06", {{"af", "value14"}, {"q", "value08"}}},
            {"key07", "value15", {{"af", "value05"}, {"o", "value08"}}},
            {"key08", "key08", {{"af", "value16"}, {"o", "value08"}}},
            {"value19", "value31", {{"i", "value18.example"}, {"x", "value20"}, {"at", "value21"}, {"au", "value21"}}},
            {"value10", "value31", {{"g", "/value22/value23"}, {"i", "value18.example"}, {"o", "value11"}, {"at", "value21"}, {"au", "value21"}}},
            {"value10", "value31", {{"i", "value18.example"}, {"o", "value07"}, {"y", "/bin/value24"}, {"at", "value21"}, {"au", "value21"}}},
            {"key12", "value25", {{"d", "value32"}, {"k", "value33"}}},
            {"key13", "value25", {{"d", "value32"}, {"k", "value33"}}},
            {"key14", "key14", {{"ad", "value27"}}},
        };

        const auto seedData = [&](NYdb::NTable::TTableClient& client) {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (size_t index = 0; index < seedRows.size(); ++index) {
                const auto& seed = seedRows[index];
                rows.AddListItem()
                    .BeginStruct()
                    .AddMember("a").Timestamp(dataTime + TDuration::Seconds(index + 1))
                    .AddMember("b").Utf8(seed.B)
                    .AddMember("c").Utf8(seed.C);
                for (const auto& column : optionalColumns) {
                    rows.AddMember(column);
                    if (const auto value = seed.Values.find(column); value != seed.Values.end()) {
                        rows.BeginOptional().Utf8(value->second).EndOptional();
                    } else {
                        rows.EmptyOptional(NYdb::EPrimitiveType::Utf8);
                    }
                }
                rows.EndStruct();
            }
            rows.EndList();

            const auto result = client.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        seedData(tableClient);

        const auto& queries = GetQueries();

        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        TKikimrRunner oldKikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto oldTableClient = oldKikimr.GetTableClient();
        auto oldTableSession = oldTableClient.CreateSession().GetValueSync().GetSession();
        const auto oldSchemeResult = oldTableSession.ExecuteSchemeQuery(schema).GetValueSync();
        UNIT_ASSERT_C(oldSchemeResult.IsSuccess(), oldSchemeResult.GetIssues().ToString());
        seedData(oldTableClient);

        auto queryClient = kikimr.GetQueryClient();
        auto querySessionResult = queryClient.GetSession().GetValueSync();
        UNIT_ASSERT_C(querySessionResult.IsSuccess(), querySessionResult.GetIssues().ToString());
        auto querySession = querySessionResult.GetSession();

        auto oldQueryClient = oldKikimr.GetQueryClient();
        auto oldQuerySessionResult = oldQueryClient.GetSession().GetValueSync();
        UNIT_ASSERT_C(oldQuerySessionResult.IsSuccess(), oldQuerySessionResult.GetIssues().ToString());
        auto oldQuerySession = oldQuerySessionResult.GetSession();

        for (const auto& [queryId, query] : queries) {
            const TString queryBody = queryId >= 1 && queryId <= 19
                ? TString(TStringBuilder() << "$filter_query = " << query << "\nSELECT * FROM $filter_query;")
                : query;
            const TString queryWithPragma = TStringBuilder()
                << "PRAGMA ydb.DqChannelVersion = \"1\";\n"
                << "PRAGMA OrderedColumns;\n"
                << queryBody;
            auto explainResult = querySession.ExecuteQuery(
                queryWithPragma,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
            ).ExtractValueSync();
            UNIT_ASSERT_C(explainResult.IsSuccess(),
                "query " << queryId << " failed to explain: " << explainResult.GetIssues().ToString());

            auto result = querySession.ExecuteQuery(
                queryWithPragma,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute)
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "query " << queryId << " failed with new RBO: " << result.GetIssues().ToString());

            auto oldResult = oldQuerySession.ExecuteQuery(
                queryWithPragma,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute)
            ).ExtractValueSync();
            UNIT_ASSERT_C(oldResult.IsSuccess(),
                "query " << queryId << " failed with old optimizer: " << oldResult.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 1, "Unexpected result-set count for query " << queryId);
            UNIT_ASSERT_VALUES_EQUAL_C(oldResult.GetResultSets().size(), 1, "Unexpected old-optimizer result-set count for query " << queryId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                FormatResultSetYson(result.GetResultSet(0)),
                FormatResultSetYson(oldResult.GetResultSet(0)),
                "Result mismatch for one-day query " << queryId);
        }
    }

    Y_UNIT_TEST(OlapPerfWideSchemaCompilationTime) {
        // ya make ... --test-param ENABLE_PERF_COMPILATION
        const auto perfCompilationEnabled = GetTestParam("ENABLE_PERF_COMPILATION");
        if (perfCompilationEnabled.empty()) {
            return;
        }

        const TString schema = BuildSchema(3500);
        auto queries = GetQueries();
        queries.emplace_back(24, R"(SELECT * FROM `/Root/t1` WHERE af = "value01" LIMIT 10;)");
        std::map<TString, ui64> appliedRuleCounts;

        const auto measureCompilationTime = [&](bool enableNewRbo) {
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(enableNewRbo);
            appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
            appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
            appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
            appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

            TCapturedLog rboLog;
            auto kikimrSettings = NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false);
            if (enableNewRbo) {
                kikimrSettings.SetLogCapture(rboLog);
                kikimrSettings.LogSettings = TTestLogSettings().AddLogPriority(
                    NKikimrServices::KQP_YQL, NActors::NLog::EPriority::PRI_TRACE);
                kikimrSettings.LogSettings->DefaultLogPriority = NActors::NLog::EPriority::PRI_CRIT;
            }

            TKikimrRunner kikimr(kikimrSettings);
            auto tableClient = kikimr.GetTableClient();
            auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
            const auto schemeResult = tableSession.ExecuteSchemeQuery(schema).GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

            auto queryClient = kikimr.GetQueryClient();
            auto querySessionResult = queryClient.GetSession().GetValueSync();
            UNIT_ASSERT_C(querySessionResult.IsSuccess(), querySessionResult.GetIssues().ToString());
            auto querySession = querySessionResult.GetSession();

            std::vector<ui64> compilationTimes;
            compilationTimes.reserve(queries.size());
            for (const auto& [queryId, query] : queries) {
                const TString queryBody = queryId >= 1 && queryId <= 19
                    ? TString(TStringBuilder() << "$filter_query = " << query << "\nSELECT * FROM $filter_query;")
                    : query;
                const TString queryWithPragma = TStringBuilder()
                    << "PRAGMA ydb.DqChannelVersion = \"1\";\n"
                    << "PRAGMA OrderedColumns;\n"
                    << queryBody;
                const TInstant start = TInstant::Now();
                auto explainResult = querySession.ExecuteQuery(
                    queryWithPragma,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
                const TDuration elapsed = TInstant::Now() - start;

                UNIT_ASSERT_C(explainResult.IsSuccess(),
                    (enableNewRbo ? "New RBO" : "Old optimizer")
                        << " failed to explain 3500-column query " << queryId << ": "
                        << explainResult.GetIssues().ToString());
                compilationTimes.push_back(elapsed.MicroSeconds());
            }

            if (enableNewRbo) {
                const TString logStorage = rboLog.Snapshot();
                const TStringBuf log = logStorage;
                const TStringBuf marker = "Applied rule:";
                size_t position = 0;
                while ((position = log.find(marker, position)) != TStringBuf::npos) {
                    const size_t ruleStart = position + marker.size();
                    size_t ruleEnd = log.find('\n', ruleStart);
                    if (ruleEnd == TStringBuf::npos) {
                        ruleEnd = log.size();
                    }
                    if (ruleEnd > ruleStart && log[ruleEnd - 1] == '\r') {
                        --ruleEnd;
                    }
                    ++appliedRuleCounts[TString(log.SubStr(ruleStart, ruleEnd - ruleStart))];
                    position = ruleEnd;
                }
            }
            return compilationTimes;
        };

        const auto oldOptimizerTimes = measureCompilationTime(false);
        const auto newOptimizerTimes = measureCompilationTime(true);
        ui64 totalAppliedRules = 0;

        Cerr << "3500-column new RBO applied-rule counts:" << Endl;
        for (const auto& [ruleName, count] : appliedRuleCounts) {
            totalAppliedRules += count;
            Cerr << "  " << ruleName << ": " << count << Endl;
        }
        Cerr << "3500-column new RBO total rule applications: " << totalAppliedRules << Endl;

        ui64 oldOptimizerTotal = 0;
        ui64 newOptimizerTotal = 0;
        for (ui32 index = 0; index < queries.size(); ++index) {
            oldOptimizerTotal += oldOptimizerTimes[index];
            newOptimizerTotal += newOptimizerTimes[index];
            Cerr << "3500-column EXPLAIN query " << queries[index].first
                 << ": old optimizer=" << oldOptimizerTimes[index]
                 << " us, new optimizer=" << newOptimizerTimes[index] << " us" << Endl;
        }
        Cerr << "3500-column EXPLAIN total: old optimizer=" << oldOptimizerTotal
             << " us, new optimizer=" << newOptimizerTotal << " us" << Endl;
    }

    Y_UNIT_TEST(PatternHint_ComplexLike) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/likeHint` (
                id Int64 NOT NULL,
                message String,
                PRIMARY KEY (id)
            )
            WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        TStreamExecScanQuerySettings scanSettings;
        scanSettings.Explain(true);
        auto it = tableClient.StreamExecuteScanQuery(
            R"(SELECT id FROM `/Root/likeHint` WHERE message ILIKE '%aaa%bbb%')", scanSettings).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto result = CollectStreamResult(it);
        // The new optimizer explain plan has no SsaProgram key. The hint is a binary atom on
        // KqpOlapApply. "%aaa%bbb%" encodes as that hex; a plain String literal does not.
        const TString ast(result.QueryStats->Getquery_ast());
        UNIT_ASSERT_C(ast.Contains("KqpOlapApply"), ast);
        UNIT_ASSERT_C(ast.Contains("x\"256161612562626225\""), ast);
        // CaseSensitive false is a quoted atom. A bare 'false is not how this printer emits it.
        UNIT_ASSERT_C(ast.Contains("'\"false\""), ast);
    }

    // As in the old optimizer, the column shard computes JSON_VALUE and JSON_EXISTS itself, with the native kernels
    // that can use JSON indexes, and passes only the JSON_VALUE result into a KqpOlapApply.
    Y_UNIT_TEST(PredicatePushdown_JsonUsesNativeKernels) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            const auto res = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    j Json,
                    jd JsonDocument,
                    PRIMARY KEY (id)
                ) WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [id, json] : std::vector<std::pair<i64, std::optional<std::string>>>{
                 {1, R"({"x": "v", "n": "5"})"}, {2, R"({"x": "w", "n": "1"})"}, {3, R"({"y": 1})"}, {4, std::nullopt}}) {
            rows.AddListItem().BeginStruct().AddMember("id").Int64(id).AddMember("j").OptionalJson(json)
                .AddMember("jd").OptionalJsonDocument(json).EndStruct();
        }
        rows.EndList();
        const auto upsert = db.BulkUpsert("/Root/foo", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        struct TCase {
            TString Predicate;
            TString Expected;
            // Callables the plan must have, and must not have. "(KqpOlapApply " is not KqpOlapApplyColumnArg.
            std::vector<TString> Present;
            std::vector<TString> Absent;
        };

        const std::vector<TCase> cases = {
            {R"(JSON_VALUE(jd, "$.x") = "v")", "[[1]]", {"KqpOlapJsonValue"}, {"(KqpOlapApply ", "Json2."}},
            {R"(JSON_VALUE(j, "$.x") = "v")", "[[1]]", {"KqpOlapJsonValue"}, {"(KqpOlapApply ", "Json2."}},
            {R"(JSON_EXISTS(jd, "$.y"))", "[[3]]", {"KqpOlapJsonExists"}, {"(KqpOlapApply ", "Json2."}},
            {R"(NOT JSON_EXISTS(jd, "$.x"))", "[[3]]", {"KqpOlapJsonExists"}, {"(KqpOlapApply ", "Json2."}},
            {R"(JSON_VALUE(jd, "$.x") = "v" OR JSON_EXISTS(jd, "$.y"))", "[[1];[3]]", {"KqpOlapJsonValue", "KqpOlapJsonExists"},
                {"(KqpOlapApply ", "Json2."}},
            // KqpOlapApply gets the JSON_VALUE result, not the whole JSON column.
            {R"(CAST(JSON_VALUE(jd, "$.n") AS Int32) > 1)", "[[1]]", {"(KqpOlapApply ", "KqpOlapJsonValue"}, {"Json2."}},
            // With RETURNING the semantics differ from the native kernel, so the whole column goes to KqpOlapApply.
            {R"(JSON_VALUE(jd, "$.x" RETURNING Utf8) = "v")", "[[1]]", {"(KqpOlapApply "}, {"KqpOlapJsonValue"}},
        };

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "SELECT id FROM `/Root/foo` WHERE " + testCase.Predicate + " ORDER BY id;";
            auto explain = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("KqpOlapFilter"), query << ", AST: " << ast);
            for (const auto& callable : testCase.Present) {
                UNIT_ASSERT_C(ast.Contains(callable), query << ": no " << callable << ", AST: " << ast);
            }
            for (const auto& callable : testCase.Absent) {
                UNIT_ASSERT_C(!ast.Contains(callable), query << ": unexpected " << callable << ", AST: " << ast);
            }

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    // As in the old optimizer, a simple ILIKE runs as a direct kernel of the column shard, not through KqpOlapApply,
    // and OptEnableOlapFastAsciiIgnoreCase picks the fast contains kernel.
    Y_UNIT_TEST(PredicatePushdown_SimpleILikeUsesDirectKernel) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            const auto res = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    str String,
                    u_str Utf8,
                    PRIMARY KEY (id)
                ) WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [id, value] : std::vector<std::pair<i64, std::optional<std::string>>>{
                 {1, "foobar"}, {2, "baz"}, {3, "fooqux"}, {4, std::nullopt}}) {
            rows.AddListItem().BeginStruct().AddMember("id").Int64(id).AddMember("str").OptionalString(value)
                .AddMember("u_str").OptionalUtf8(value).EndStruct();
        }
        rows.EndList();
        const auto upsert = db.BulkUpsert("/Root/foo", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        struct TCase {
            TString Pragmas;
            TString Predicate;
            TString Expected;
            TString Kernel;
        };

        const TString like = "PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; ";
        const TString fast = like + "PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = 'true'; ";
        const std::vector<TCase> cases = {
            {like, "str ILIKE '%FOO%'", "[[1];[3]]", "String._yql_AsciiContainsIgnoreCase"},
            {like, "u_str ILIKE '%FOO%'", "[[1];[3]]", "String._yql_AsciiContainsIgnoreCase"},
            {like, "u_str ILIKE 'FOO%'", "[[1];[3]]", "String._yql_AsciiStartsWithIgnoreCase"},
            {like, "str ILIKE '%QUX'", "[[3]]", "String._yql_AsciiEndsWithIgnoreCase"},
            {like, "u_str ILIKE 'BAZ'", "[[2]]", "String._yql_AsciiEqualsIgnoreCase"},
            // The IgnoreCase callables take a NULL as no match, so NOT ILIKE keeps the NULL row, also without pushdown.
            {like, "str NOT ILIKE '%FOO%'", "[[2];[4]]", "String._yql_AsciiContainsIgnoreCase"},
            {fast, "str ILIKE '%FOO%'", "[[1];[3]]", "OlapKernels._yql_AsciiContainsIgnoreCase"},
            {fast, "u_str ILIKE '%FOO%'", "[[1];[3]]", "OlapKernels._yql_AsciiContainsIgnoreCase"},
        };

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = testCase.Pragmas + "SELECT id FROM `/Root/foo` WHERE " + testCase.Predicate + " ORDER BY id;";
            auto explain = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("KqpOlapUdf") && ast.Contains(testCase.Kernel), query << ", AST: " << ast);
            UNIT_ASSERT_C(!ast.Contains("(KqpOlapApply "), query << ", AST: " << ast);
            if (testCase.Kernel.StartsWith("OlapKernels.")) {
                UNIT_ASSERT_C(!ast.Contains("String._yql_AsciiContainsIgnoreCase"), query << ", AST: " << ast);
            }

            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    // Pins the kernels each kind of predicate is pushed with, so that a change of the pushdown for some predicates
    // keeps the plans of the others, and checks the rows against the same query without pushdown.
    Y_UNIT_TEST(PredicatePushdown_KernelsByPredicate) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            const auto res = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/t` (
                    id Int64 NOT NULL,
                    i32 Int32,
                    i64 Int64,
                    d Double,
                    s String,
                    u Utf8,
                    j Json,
                    jd JsonDocument,
                    ts Timestamp,
                    PRIMARY KEY (id)
                ) WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }

        struct TRow {
            i64 Id;
            std::optional<i32> I32;
            std::optional<i64> I64;
            std::optional<double> D;
            std::optional<std::string> S;
            std::optional<std::string> U;
            std::optional<std::string> Json;
            std::optional<TInstant> Ts;
        };
        const std::vector<TRow> tableRows = {
            {1, 1, 10, 0.5, "a", "a", R"({"x": "v", "n": "5", "a.b": "v", "a": [{"b": "v"}]})", TInstant::ParseIso8601("2021-01-01T00:00:00Z")},
            {2, 2, 3, 2.0, "abcx", "ABC", R"({"x": "w", "n": "1", "y": 1, "a": [{"b": "w"}]})", TInstant::ParseIso8601("2019-01-01T00:00:00Z")},
            {3, std::nullopt, 7, 1.0, "xABC", "zabcz", R"({"x": "abc"})", std::nullopt},
            {4, 3, std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt, TInstant::ParseIso8601("2022-01-01T00:00:00Z")},
            {5, 0, 0, 3.0, "abc", "b", R"({"y": 2})", TInstant::ParseIso8601("2020-06-01T00:00:00Z")},
        };
        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& row : tableRows) {
            rows.AddListItem().BeginStruct()
                .AddMember("id").Int64(row.Id)
                .AddMember("i32").OptionalInt32(row.I32)
                .AddMember("i64").OptionalInt64(row.I64)
                .AddMember("d").OptionalDouble(row.D)
                .AddMember("s").OptionalString(row.S)
                .AddMember("u").OptionalUtf8(row.U)
                .AddMember("j").OptionalJson(row.Json)
                .AddMember("jd").OptionalJsonDocument(row.Json)
                .AddMember("ts").OptionalTimestamp(row.Ts)
                .EndStruct();
        }
        rows.EndList();
        const auto upsert = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        // "(KqpOlapApply " is a call, unlike KqpOlapApplyColumnArg.
        const std::vector<TString> kernels = {"KqpOlapFilter", "KqpOlapJsonValue", "KqpOlapJsonExists", "KqpOlapUdf", "(KqpOlapApply ", "Json2.",
            "OlapKernels."};
        struct TCase {
            TString Pragmas;
            TString Predicate;
            // The kernels from the list above which the plan has.
            std::vector<TString> Kernels;
        };

        const TString like = "PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; ";
        const TString fast = like + "PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = 'true'; ";
        const std::vector<TString> filter = {"KqpOlapFilter"};
        const std::vector<TString> apply = {"KqpOlapFilter", "(KqpOlapApply "};
        const std::vector<TCase> cases = {
            {"", "i32 = 1", filter},
            {"", "i32 > 1 AND s = 'a'", filter},
            {"", "i32 = 1 OR u = 'a'u", filter},
            {"", "NOT (i32 = 1)", filter},
            {"", "i32 IN (1, 2, 3)", filter},
            {"", "s LIKE 'ab%'", filter},
            {"", "u LIKE '%ab%'", filter},
            {"", "s ILIKE '%ab%'", apply},
            {"", "COALESCE(i32, 0) > 1", apply},
            {"", "IF(i32 > 1, i32, 0) = 2", apply},
            {"", "i32 + 1 = 2", filter},
            {"", "i64 * 2 > 10", filter},
            {"", "d < 1.5", filter},
            {"", "ts > Timestamp('2020-01-01T00:00:00Z')", filter},
            {"", "s IS NULL", filter},
            {"", "u IS NOT NULL", filter},
            {"", "LENGTH(s) > 2", apply},
            {"", "s || 'x' = 'ax'", {}},
            {"", "StartsWith(u, 'a'u)", filter},
            {"", "CAST(s AS Utf8) = 'a'u", apply},
            {"", "i32 = 1 AND (s = 'a' OR NOT (u = 'b'u))", filter},
            {"", "s = 'a' XOR i32 = 2", apply},
            // The column shard computes JSON_VALUE and JSON_EXISTS itself, as in the old optimizer.
            {"", R"(JSON_VALUE(j, "$.x") = "v")", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            {"", R"(JSON_VALUE(jd, "$.x") = "v")", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            {"", R"(JSON_VALUE(jd, "$.\"a.b\"") = "v")", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            {"", R"(JSON_VALUE(jd, "$.a[0].b") != "v")", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            {"", R"(JSON_EXISTS(j, "$.x"))", {"KqpOlapFilter", "KqpOlapJsonExists"}},
            {"", R"(NOT JSON_EXISTS(jd, "$.x"))", {"KqpOlapFilter", "KqpOlapJsonExists"}},
            {"", R"(JSON_VALUE(jd, "$.x") = "v" AND i32 = 1)", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            {"", R"(JSON_VALUE(jd, "$.x") = "v" OR JSON_EXISTS(jd, "$.y"))", {"KqpOlapFilter", "KqpOlapJsonValue", "KqpOlapJsonExists"}},
            {"", R"(JSON_VALUE(jd, "$.x") LIKE "%v%")", {"KqpOlapFilter", "KqpOlapJsonValue"}},
            // KqpOlapApply gets the JSON_VALUE result, not the whole JSON column.
            {"", R"(CAST(JSON_VALUE(jd, "$.n") AS Int32) > 1)", {"KqpOlapFilter", "KqpOlapJsonValue", "(KqpOlapApply "}},
            {"", R"(LENGTH(JSON_VALUE(j, "$.x")) > 1)", {"KqpOlapFilter", "KqpOlapJsonValue", "(KqpOlapApply "}},
            {"", R"(COALESCE(JSON_VALUE(jd, "$.x"), "d") = "v")", {"KqpOlapFilter", "KqpOlapJsonValue", "(KqpOlapApply "}},
            // RETURNING has other semantics than the native kernel, so the whole column goes to KqpOlapApply.
            {"", R"(JSON_VALUE(jd, "$.x" RETURNING Int32) = 1)", {"KqpOlapFilter", "(KqpOlapApply ", "Json2."}},
            // A simple ILIKE is a direct kernel, and the pragma picks the fast contains kernel.
            {like, "s ILIKE '%abc%'", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, "u ILIKE 'abc%'", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, "s ILIKE '%abc'", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, "u ILIKE 'abc'", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, "s NOT ILIKE '%abc%'", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, "u ILIKE '%abc%' AND i32 = 1", {"KqpOlapFilter", "KqpOlapUdf"}},
            {like, R"(JSON_VALUE(jd, "$.x") ILIKE '%abc%')", {"KqpOlapFilter", "KqpOlapJsonValue", "KqpOlapUdf"}},
            {fast, "s ILIKE '%abc%'", {"KqpOlapFilter", "KqpOlapUdf", "OlapKernels."}},
            {fast, "u ILIKE '%abc%'", {"KqpOlapFilter", "KqpOlapUdf", "OlapKernels."}},
        };

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query) {
            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            return FormatResultSetYson(result.GetResultSet(0));
        };
        for (const auto& testCase : cases) {
            const TString select = "SELECT id FROM `/Root/t` WHERE " + testCase.Predicate + " ORDER BY id;";
            const TString query = testCase.Pragmas + select;
            auto explain = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            for (const auto& kernel : kernels) {
                const bool expected = std::find(testCase.Kernels.begin(), testCase.Kernels.end(), kernel) != testCase.Kernels.end();
                UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains(kernel), expected, query << ": " << kernel << ", AST: " << ast);
            }

            const auto withoutPushdown = execute(testCase.Pragmas + "PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; " + select);
            CompareYson(withoutPushdown, execute(query));
        }
    }

}

// Ported from ut/olap/aggregations_ut.cpp to run with the new optimizer, which aggregates blocks with
// DqPhyHashCombine instead of BlockCombineHashed and BlockMergeFinalizeHashed.
// Not ported: Aggregation_NoPushdownOnDisabledEmitAggApply, since YqlSelect does not support
// PRAGMA DisableEmitAggApply.
Y_UNIT_TEST_SUITE(KqpRboOlapAggregations) {
    NKikimrConfig::TTableServiceConfig NewRboTableServiceConfig() {
        NKikimrConfig::TTableServiceConfig config;
        config.SetEnableNewRBO(true);
        config.SetEnableFallbackToYqlOptimizer(false);
        return config;
    }

    TKikimrSettings NewRboSettings() {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->MergeFrom(NewRboTableServiceConfig());
        return settings;
    }

    void WriteAggregationTestData(TKikimrRunner& kikimr) {
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 10000, 3000000, 1000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 11000, 3001000, 1000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 12000, 3002000, 1000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 13000, 3003000, 1000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 14000, 3004000, 1000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 20000, 2000000, 7000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 30000, 1000000, 11000);
    }

    // DqPhyHashCombine reads blocks unless its input is converted to rows right before it.
    bool HasBlockHashCombine(const TString& ast) {
        return ast.Contains("DqPhyHashCombine") && !ast.Contains("DqPhyHashCombine (ToFlow (WideFromBlocks");
    }

    // TestOlapTableBase, TestOlapTableInternal and TestTableWithNulls from ut/olap/helpers,
    // running the cases with the new optimizer.
    void TestNewRboOlapTableBase(const std::vector<TOlapTestCase>& cases) {
        auto settings = NewRboSettings().SetColumnShardReaderClassName("SIMPLE");
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();
        Tests::NCommon::TLoggerInit(kikimr).SetComponents({ NKikimrServices::GROUPED_MEMORY_LIMITER, NKikimrServices::TX_COLUMNSHARD_SCAN }, "CS").Initialize();

        WriteAggregationTestData(kikimr);

        for (auto&& i : cases) {
            const TString queryFixed = i.GetFixedQuery();
            {
                auto it = tableClient.StreamExecuteScanQuery(queryFixed).GetValueSync();
                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                TString result = StreamResultToYson(it);
                if (!i.GetExpectedReply().empty()) {
                    CompareYson(result, i.GetExpectedReply());
                }
            }
            CheckPlanForAggregatePushdown(queryFixed, tableClient, i.GetExpectedPlanOptions(), i.GetExpectedReadNodeType());
        }
    }

    void TestNewRboOlapTableInternal(const std::vector<TOlapTestCase>& cases) {
        TPortManager tp;
        ui16 mbusport = tp.GetPort(2134);
        auto settings = Tests::TServerSettings(mbusport)
            .SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(2).SetColumnShardReaderClassName("SIMPLE");
        settings.AppConfig->MutableTableServiceConfig()->MergeFrom(NewRboTableServiceConfig());

        Tests::TServer::TPtr server = new Tests::TServer(settings);

        auto runtime = server->GetRuntime();
        Tests::NCommon::TLoggerInit(runtime).Initialize();
        Tests::NCommon::TLoggerInit(runtime).SetComponents({ NKikimrServices::GROUPED_MEMORY_LIMITER }, "CS").Initialize();
        auto sender = runtime->AllocateEdgeActor();

        InitRoot(server, sender);

        ui32 numShards = 1;
        ui32 numIterations = 10;
        TLocalHelper(*server).CreateTestOlapTable("olapTable", "olapStore", numShards, numShards);
        const ui32 iterationPackSize = 2000;
        for (ui64 i = 0; i < numIterations; ++i) {
            TLocalHelper(*server).SendDataViaActorSystem("/Root/olapStore/olapTable", 0, 1000000 + i * 1000000, iterationPackSize);
        }

        TOlapTestCase currentTest;
        auto captureEvents = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            switch (ev->GetTypeRewrite()) {
                case NKqp::TKqpComputeEvents::EvScanData:
                {
                    auto* msg = ev->Get<NKqp::TEvKqpCompute::TEvScanData>();
                    Y_ABORT_UNLESS(currentTest.MutableLimitChecker().CheckExpectedLimitOnScanData(msg->ArrowBatch ? msg->ArrowBatch->num_rows() : 0));
                    Y_ABORT_UNLESS(currentTest.MutableRecordChecker().CheckExpectedOnScanData(msg->ArrowBatch ? msg->ArrowBatch->num_columns() : 0));
                    break;
                }
                case TEvDataShard::EvKqpScan:
                {
                    auto* msg = ev->Get<TEvDataShard::TEvKqpScan>();
                    Y_ABORT_UNLESS(currentTest.MutableLimitChecker().CheckExpectedLimitOnScanTask(msg->Record.GetItemsLimit()));
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime->SetObserverFunc(captureEvents);

        for (auto&& i : cases) {
            const TString queryFixed = i.GetFixedQuery();
            currentTest = i;
            auto streamSender = runtime->AllocateEdgeActor();
            NDataShard::NKqpHelpers::SendRequest(*runtime, streamSender, NDataShard::NKqpHelpers::MakeStreamRequest(streamSender, queryFixed, false));
            auto ev = runtime->GrabEdgeEventRethrow<NKqp::TEvKqpCompute::TEvScanData>(streamSender, TDuration::Seconds(10));
            Y_ABORT_UNLESS(currentTest.CheckFinished());
        }
    }

    void TestNewRboOlapTable(const std::vector<TOlapTestCase>& cases) {
        TestNewRboOlapTableBase(cases);
        TestNewRboOlapTableInternal(cases);
    }

    void TestNewRboTableWithNulls(const std::vector<TOlapTestCase>& cases, const bool genericQuery = false) {
        TKikimrRunner kikimr(NewRboSettings());

        Tests::NCommon::TLoggerInit(kikimr).Initialize();
        TTableWithNullsHelper(kikimr).CreateTableWithNulls();
        WriteTestDataForTableWithNulls(kikimr, "/Root/tableWithNulls");

        if (!genericQuery) {
            auto tableClient = kikimr.GetTableClient();
            for (auto&& i : cases) {
                RunTestCaseWithClient(i, tableClient);
                CheckPlanForAggregatePushdown(i.GetFixedQuery(), tableClient,
                    i.GetExpectedPlanOptions(), i.GetExpectedReadNodeType());
            }
        } else {
            auto queryClient = kikimr.GetQueryClient();
            for (auto&& i : cases) {
                RunTestCaseWithClient(i, queryClient);
                CheckPlanForAggregatePushdown(i.GetFixedQuery(), queryClient,
                    i.GetExpectedPlanOptions(), i.GetExpectedReadNodeType());
            }
        }
    }

    Y_UNIT_TEST(Aggregation) {
        TKikimrRunner kikimr(NewRboSettings());

        TLocalHelper(kikimr).CreateTestOlapTable();

        auto tableClient = kikimr.GetTableClient();

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[0u;]])");
        }

        WriteAggregationTestData(kikimr);

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*), MAX(`resource_id`), MAX(`timestamp`), MIN(LENGTH(`message`))
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;["40999"];[3004999u];[1036u]]])");
        }

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");
        }

        {
            auto alterQuery = TStringBuilder() <<
                R"(
                ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`)
                )";
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");
        }
    }

    Y_UNIT_TEST(AggregationCountPushdown) {
        TKikimrRunner kikimr(NewRboSettings());

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();

        WriteAggregationTestData(kikimr);
        while (csController->GetCompactionFinishedCounter().Val() == 0) {
            Cout << "Wait indexation..." << Endl;
            Sleep(TDuration::Seconds(2));
        }
        YDB_LOG_VERIFY(Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetSize());

        {
            TString query = R"(
                --!syntax_v1
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/olapStore/olapTable`
            )";
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");

            // The new optimizer does not print the SSA program of a read, so only the AST is checked.
            CheckPlanForAggregatePushdown(query, tableClient, { "TKqpOlapAgg" }, "");
        }
    }

    Y_UNIT_TEST(AggregationCountGroupByPushdown) {
        TKikimrRunner kikimr(NewRboSettings());

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();

        WriteAggregationTestData(kikimr);

        {
            TString query = R"(
                --!syntax_v1
                PRAGMA Kikimr.OptUseFinalizeByKey;
                SELECT
                    level, COUNT(level)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
            )";
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[[0];4600u];[[1];4600u];[[2];4600u];[[3];4600u];[[4];4600u]])");

            // The new optimizer does not print the SSA program of a read, so only the AST is checked.
            CheckPlanForAggregatePushdown(query, tableClient, { AGG_OPERATOR_NAMES }, "");
        }
    }

    Y_UNIT_TEST_TWIN(DisableBlockEngineInAggregationWithSpilling, AllowSpilling) {
        auto settings = NewRboSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetBlockChannelsMode(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE);
        if (AllowSpilling) {
            settings.AppConfig.MutableTableServiceConfig()->SetEnableSpillingNodes("Aggregation");
        } else {
            settings.AppConfig.MutableTableServiceConfig()->SetEnableSpillingNodes("None");
        }
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto client = kikimr.GetQueryClient();

        WriteAggregationTestData(kikimr);

        {
            TString query = R"(
                --!syntax_v1
                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
            )";

            auto res = StreamExplainQuery(query, client);
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

            auto plan = CollectStreamResult(res);

            const auto& ast = plan.QueryStats->Getquery_ast();
            if (AllowSpilling) {
                UNIT_ASSERT_C(CheckOperatorPresentInAst(ast, AGG_OPERATOR_NAMES), ast);
            } else {
                UNIT_ASSERT_C(HasBlockHashCombine(ast), ast);
            }
        }
    }

    Y_UNIT_TEST(BlockAggregationIsChosenByDefaultForSimpleQueries) {
        auto settings = NewRboSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableSpillingNodes("None");
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto client = kikimr.GetQueryClient();

        WriteAggregationTestData(kikimr);

        const auto aggregators = {"COUNT", "SUM", "SOME", "MIN", "MAX"};

        for (const auto& aggregator : aggregators) {
            TString query = TStringBuilder()
                << "SELECT " << aggregator << "(level)"
                << R"(
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                )";

            auto res = StreamExplainQuery(query, client);
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

            auto plan = CollectStreamResult(res);

            const auto& ast = plan.QueryStats->Getquery_ast();
            UNIT_ASSERT_C(HasBlockHashCombine(ast), ast);
            UNIT_ASSERT_C(!ast.Contains("WideCombiner"), ast);
        }
    }

    Y_UNIT_TEST_TWIN(CountAllPushdown, UseLlvm) {
        TKikimrRunner kikimr(NewRboSettings());

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();

        WriteAggregationTestData(kikimr);

        {
            TString query = TStringBuilder() << R"(
                --!syntax_v1
                PRAGMA ydb.UseLlvm = ")" << (UseLlvm ? "true" : "false") << R"(";
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )";
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");

            // The new optimizer does not print the SSA program of a read, so only the AST is checked.
            CheckPlanForAggregatePushdown(query, tableClient, { "TKqpOlapAgg" }, "");
        }
    }

    Y_UNIT_TEST_TWIN(CountAllPushdownBackwardCompatibility, EnableLlvm) {
        TKikimrRunner kikimr(NewRboSettings());

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();

        WriteAggregationTestData(kikimr);

        {
            TString query = TStringBuilder() << R"(
                --!syntax_v1
                PRAGMA Kikimr.EnableLlvm = ")" << (EnableLlvm ? "true" : "false") << R"(";
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )";
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");

            // The new optimizer does not print the SSA program of a read, so only the AST is checked.
            CheckPlanForAggregatePushdown(query, tableClient, { "TKqpOlapAgg" }, "");
        }
    }

    Y_UNIT_TEST(CountAllNoPushdown) {
        TKikimrRunner kikimr(NewRboSettings());

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();

        WriteAggregationTestData(kikimr);

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                --!syntax_v1
                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[23000u;]])");
        }
    }

    Y_UNIT_TEST(Aggregation_ResultDistinctCountRI_GroupByL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, COUNT(DISTINCT resource_id)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
            )")
            .SetExpectedReply("[[[0];4600u];[[1];4600u];[[2];4600u];[[3];4600u];[[4];4600u]]")
            ;
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_ResultCountAll_FilterL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                    PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                    SELECT
                        COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE level = 2
                )")
            .SetExpectedReply("[[4600u;]]")
            .AddExpectedPlanOptions("KqpOlapFilter")
            .AddExpectedPlanOptions("TKqpOlapAgg")
            .MutableLimitChecker().SetExpectedResultCount(2)
            ;

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_ResultCountL_FilterL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 2
            )")
            .SetExpectedReply("[[4600u;]]")
            .AddExpectedPlanOptions("KqpOlapFilter")
            .AddExpectedPlanOptions("TKqpOlapAgg")
            // See https://github.com/ydb-platform/ydb/issues/7299 for explanation, why resultCount = 3
            .MutableLimitChecker().SetExpectedResultCount(3)
            ;

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_ResultCountT_FilterL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(timestamp)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 2
            )")
            .SetExpectedReply("[[4600u;]]")
            .AddExpectedPlanOptions("KqpOlapFilter")
            .AddExpectedPlanOptions("TKqpOlapAgg")
            .MutableLimitChecker().SetExpectedResultCount(2)
            ;

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_ResultCountExpr) {
        auto g = NColumnShard::TLimits::MaxBlobSizeGuard(10000);
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                    SELECT
                        COUNT(level + 2)
                    FROM `/Root/olapStore/olapTable`
                )")
            .SetExpectedReply("[[23000u;]]");
        // The new optimizer aggregates in a hash combine instead of Condense1.
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_Null) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
            )")
            .SetExpectedReply("[[0u]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_NullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/tableWithNulls`;
            )")
            .SetExpectedReply("[[5u]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_GroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 4 AND 5
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[4;1u];[5;1u]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_NullGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 6 AND 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[6;0u];[7;0u]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_NullMixGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 4 AND id < 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[5;1u];[6;0u]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_GroupByNull) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, COUNT(id), COUNT(level), COUNT(*)
                FROM `/Root/tableWithNulls`
                WHERE id > 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;5u;0u;5u]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Count_GroupByNullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, COUNT(id), COUNT(level), COUNT(*)
                FROM `/Root/tableWithNulls`
                WHERE id >= 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;5u;0u;5u];[[5];1u;1u;1u]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }


    Y_UNIT_TEST(AggregationAndFilterPushdownOnDiffCols) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(`timestamp`)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 2
            )")
            .SetExpectedReply("[[4600u;]]")
            .AddExpectedPlanOptions("TKqpOlapAgg")
            .AddExpectedPlanOptions("KqpOlapFilter");

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    AVG(level), MIN(level)
                FROM `/Root/olapStore/olapTable`
            )")
            .SetExpectedReply("[[[2.];[0]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_Null) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
            )")
            .SetExpectedReply("[[#]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_NullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    AVG(level)
                FROM `/Root/tableWithNulls`;
            )")
            .SetExpectedReply("[[[3.]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_GroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 4 AND 5
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[4;[4.]];[5;[5.]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_NullGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 6 AND 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[6;#];[7;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_NullMixGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 4 AND id < 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[5;[5.]];[6;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_GroupByNull) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, AVG(id), AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;8.;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Avg_GroupByNullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, AVG(id), AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id >= 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;8.;#];[[5];5.;[5.]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level)
                FROM `/Root/olapStore/olapTable`
            )")
            .SetExpectedReply("[[[46000;]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_Null) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
            )")
            .SetExpectedReply("[[#]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_Null_Count) {
        TOlapTestCase testCase;
        testCase
            .SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level), COUNT(*), AVG(level)
                FROM `/Root/tableWithNulls`
            )")
            .SetExpectedReply("[[[15];10u;[3.]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_NullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level)
                FROM `/Root/tableWithNulls`;
            )")
            .SetExpectedReply("[[[15]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_GroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 4 AND 5
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[4;[4]];[5;[5]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_NullGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 6 AND 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[6;#];[7;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_NullMixGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 4 AND id < 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[5;[5]];[6;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_GroupByNull) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, SUM(id), SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;40;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Sum_GroupByNullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, SUM(id), SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id >= 5
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;40;#];[[5];5;[5]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_SumL_GroupL_OrderL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, SUM(level)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
            )")
            .SetExpectedReply("[[[0];[0]];[[1];[4600]];[[2];[9200]];[[3];[13800]];[[4];[18400]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_MinL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    MIN(level)
                FROM `/Root/olapStore/olapTable`
            )")
            .SetExpectedReply("[[[0]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_MaxL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    MAX(level)
                FROM `/Root/olapStore/olapTable`
            )")
            .SetExpectedReply("[[[4]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_MinR_GroupL_OrderL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, MIN(resource_id)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
            )")
            .SetExpectedReply("[[[0];[\"10000\"]];[[1];[\"10001\"]];[[2];[\"10002\"]];[[3];[\"10003\"]];[[4];[\"10004\"]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_MaxR_GroupL_OrderL) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, MAX(resource_id)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
            )")
            .SetExpectedReply("[[[0];[\"40995\"]];[[1];[\"40996\"]];[[2];[\"40997\"]];[[3];[\"40998\"]];[[4];[\"40999\"]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_ProjectionOrder) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    resource_id, level, count(*) as c
                FROM `/Root/olapStore/olapTable`
                GROUP BY resource_id, level
                ORDER BY c, resource_id DESC LIMIT 3
            )")
            .SetExpectedReply("[[[\"40999\"];[4];1u];[[\"40998\"];[3];1u];[[\"40997\"];[2];1u]]");
        // The new optimizer does not print the SSA program of a read, so the read node is not checked.
        testCase.FillExpectedAggregationGroupByPlanOptions();
        TestNewRboOlapTable({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT SOME(level) FROM `/Root/tableWithNulls` WHERE id=1
            )")
            .SetExpectedReply("[[[1]]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");
        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_Null) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT SOME(level) FROM `/Root/tableWithNulls` WHERE id > 5
            )")
            .SetExpectedReply("[[#]]")
            .AddExpectedPlanOptions("TKqpOlapAgg");
        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_GroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 4 AND 5
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[4;[4]];[5;[5]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_NullGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 6 AND 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[6;#];[7;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_NullMixGroupBy) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    id, SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 4 AND id < 7
                GROUP BY id
                ORDER BY id;
            )")
            .SetExpectedReply("[[5;[5]];[6;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_GroupByNullMix) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, SOME(id), SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 5 AND 6
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;6;#];[[5];5;[5]]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Aggregation_Some_GroupByNull) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, SOME(id), SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id = 6
                GROUP BY level
                ORDER BY level;
            )")
            .SetExpectedReply("[[#;6;#]]");
        testCase.FillExpectedAggregationGroupByPlanOptions();

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(Blocks_NoAggPushdown) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                PRAGMA UseBlocks;
                SELECT
                    COUNT(DISTINCT id)
                FROM `/Root/tableWithNulls`;
            )")
            .SetExpectedReply("[[10u]]");

        TestNewRboTableWithNulls({ testCase });
    }

    Y_UNIT_TEST(BlockGenericWithDistinct) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    COUNT(DISTINCT id)
                FROM `/Root/tableWithNulls`
                WHERE level = 5 AND Cast(id AS String) = "5";
            )")
            .AddExpectedPlanOptions("KqpBlockReadOlapTableRanges")
            .AddExpectedPlanOptions("WideFromBlocks")
            .SetExpectedReply("[[1u]]");
        TestNewRboTableWithNulls({ testCase }, /* generic */ true);
    }

    Y_UNIT_TEST(BlockGenericSimpleAggregation) {
        TOlapTestCase testCase;
        testCase.SetQuery(R"(
                SELECT
                    level, COUNT(*), SUM(id)
                FROM `/Root/tableWithNulls`
                WHERE level = 5
                GROUP BY level
                ORDER BY level;
            )")
            .AddExpectedPlanOptions("KqpBlockReadOlapTableRanges")
            .AddExpectedPlanOptions("WideFromBlocks")
            .SetExpectedReply(R"([[[5];1u;5]])");

        TestNewRboTableWithNulls({ testCase }, /* generic */ true);
    }

    Y_UNIT_TEST(FloatSum) {
        TKikimrRunner kikimr(NewRboSettings());

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `olap_table` (
                        id Uint64 NOT NULL,
                        value Float,
                        PRIMARY KEY (id)
                    ) WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            // The new optimizer does not support VALUES, so the rows are written with a bulk upsert.
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [id, value] : std::vector<std::pair<ui64, float>>{{1, 0.4f}, {2, 0.85f}, {3, 11.3f}, {4, 7.15f}, {5, 0.3f}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Uint64(id)
                    .AddMember("value").OptionalFloat(value)
                    .EndStruct();
            }
            auto status = kikimr.GetTableClient().BulkUpsert("/Root/olap_table", rows.EndList().Build()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(R"(
                --!syntax_v1
                SELECT SUM(value) FROM `olap_table`
                WHERE id = 1
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            TString result = FormatResultSetYson(status.GetResultSet(0));
            CompareYson(result, R"([[[0.400000006;]]])");
        }
    }

    // As in the old optimizer, PRAGMA OptEnableOlapProvideComputeSharding passes the keys of an aggregate to the column
    // table read under it, so column shards send all rows of a key to one compute task.
    Y_UNIT_TEST(AggregationProvidesComputeShardingKeys) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);
        auto client = kikimr.GetTableClient();

        const TString aggregates = R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";)";
        const TString sharding = R"(PRAGMA Kikimr.OptEnableOlapProvideComputeSharding = "true";)";
        const std::vector<TString> queries = {
            // An aggregate column shards compute.
            "SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level",
            // A key range: the physical query builder rebuilds the read settings and must keep the keys.
            "SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` WHERE `timestamp` >= Timestamp(\"1970-01-01T00:00:01.000100Z\") "
                "GROUP BY level ORDER BY level",
            // An aggregate of an expression, which column shards do not compute.
            "SELECT level, MAX(LENGTH(message)) AS m FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level",
        };

        const auto getAst = [&](const TString& query) {
            TStreamExecScanQuerySettings explainSettings;
            explainSettings.Explain(true);
            auto explain = client.StreamExecuteScanQuery(query, explainSettings).GetValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
            return TString{CollectStreamResult(explain).QueryStats->Getquery_ast()};
        };
        const auto getRows = [&](const TString& query) {
            auto it = client.StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return StreamResultToYson(it);
        };
        for (const auto& query : queries) {
            const auto ast = getAst(aggregates + sharding + query);
            UNIT_ASSERT_C(ast.Contains("GroupByFieldNames"), query << ", AST: " << ast);
            UNIT_ASSERT_C(!getAst(aggregates + query).Contains("GroupByFieldNames"), query);
            CompareYson(getRows(aggregates + query), getRows(aggregates + sharding + query));
        }
    }

    // As in the old optimizer, an aggregate computes identical aggregations once, so column shards compute one COUNT(*)
    // for both COUNT(*) of a query.
    Y_UNIT_TEST(AggregationComputesDuplicatesOnce) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        TLocalHelper(kikimr).CreateTestOlapTable();
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 0, 1000000, 300, true);
        auto client = kikimr.GetTableClient();

        const TString aggregates = R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";)";
        struct TCase {
            TString Query;
            // The same rows, without duplicate aggregations.
            TString Expected;
            // The aggregation in the column shard program.
            TString Aggregation;
        };
        const std::vector<TCase> cases = {
            {"SELECT level, COUNT(*) AS c, COUNT(*) AS d FROM `/Root/olapStore/olapTable` GROUP BY level ORDER BY level",
             "SELECT level, c, c AS d FROM (SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level) ORDER BY level",
             R"('"count" '"*")"},
            {"SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level HAVING COUNT(*) > 50 ORDER BY level",
             "SELECT level, c FROM (SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level) WHERE c > 50 ORDER BY level",
             R"('"count" '"*")"},
            {"SELECT SUM(level) AS a, SUM(level) AS b, COUNT(level) AS c FROM `/Root/olapStore/olapTable`",
             "SELECT a, a AS b, c FROM (SELECT SUM(level) AS a, COUNT(level) AS c FROM `/Root/olapStore/olapTable`)",
             R"('"sum" '"level")"},
        };

        const auto getAst = [&](const TString& query) {
            TStreamExecScanQuerySettings explainSettings;
            explainSettings.Explain(true);
            auto explain = client.StreamExecuteScanQuery(query, explainSettings).GetValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
            return TString{CollectStreamResult(explain).QueryStats->Getquery_ast()};
        };
        const auto getRows = [&](const TString& query) {
            auto it = client.StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return StreamResultToYson(it);
        };
        const auto count = [](const TString& text, const TString& part) {
            size_t result = 0;
            for (auto pos = text.find(part); pos != TString::npos; pos = text.find(part, pos + part.size())) {
                ++result;
            }
            return result;
        };
        for (const auto& [query, expected, aggregation] : cases) {
            const auto ast = getAst(aggregates + query);
            UNIT_ASSERT_C(ast.Contains("TKqpOlapAgg"), query << ", AST: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(count(ast, aggregation), 1, query << ", AST: " << ast);
            const auto rows = getRows(expected);
            CompareYson(rows, getRows(query));
            CompareYson(rows, getRows(aggregates + query));
        }
    }

    Y_UNIT_TEST_TWIN(AggregationUuidPushdown, NewRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/uuids` (
                id Uint64 NOT NULL,
                g Uint64 NOT NULL,
                u Uuid,
                required_u Uuid NOT NULL,
                PRIMARY KEY (id)
            ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const TUuidValue first("11111111-1111-1111-1111-111111111111");
        const TUuidValue second("22222222-2222-2222-2222-222222222222");
        TValueBuilder rows;
        rows.BeginList();
        for (ui64 id = 0; id < 6; ++id) {
            rows.AddListItem().BeginStruct()
                .AddMember("id").Uint64(id)
                .AddMember("g").Uint64(id < 3 ? 0 : id == 3 ? 1 : 2)
                .AddMember("required_u").Uuid(id == 0 ? first : second)
                .AddMember("u");
            if (id == 2 || id == 3) {
                rows.EmptyOptional(EPrimitiveType::Uuid);
            } else {
                rows.BeginOptional().Uuid(id == 0 ? first : second).EndOptional();
            }
            rows.EndStruct();
        }
        const auto written = client.BulkUpsert("/Root/uuids", rows.EndList().Build()).GetValueSync();
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());

        const auto run = [&](const TString& query) {
            auto stream = client.StreamExecuteScanQuery(query,
                TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), query << ": " << stream.GetIssues().ToString());
            return CollectStreamResult(stream);
        };
        const auto check = [&](const TString& query, bool expectPushdown) {
            const auto expected = run(R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "false"; )" + query);
            const auto actual = run(R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; )" + query);
            CompareYson(expected.ResultSetYson, actual.ResultSetYson);
            UNIT_ASSERT(actual.QueryStats);
            const auto& ast = actual.QueryStats->Getquery_ast();
            UNIT_ASSERT_C(!ast.empty(), query);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.find("TKqpOlapAgg") != std::string::npos, expectPushdown,
                                       query << ", AST: " << ast);
        };

        // Check each unsupported aggregate separately, including when mixed with a supported COUNT.
        for (const TString column : {"u", "required_u"}) {
            for (const TString function : {"MIN", "MAX"}) {
                const TString value = function + "(" + column + ")";
                check("SELECT g, COUNT(u), " + value + " FROM `/Root/uuids` GROUP BY g ORDER BY g", false);
                for (const TString suffix : {"", " WHERE g = 1", " WHERE g = 100"}) {
                    check("SELECT COUNT(u), " + value + " FROM `/Root/uuids`" + suffix, false);
                }
            }
            // SOME is deterministic here: each group has only identical values or only NULLs.
            check("SELECT g, SOME(" + column + ") FROM `/Root/uuids` WHERE g > 0 GROUP BY g ORDER BY g", false);
            for (const TString suffix : {" WHERE g = 1", " WHERE g = 2", " WHERE g = 100"}) {
                check("SELECT SOME(" + column + ") FROM `/Root/uuids`" + suffix, false);
            }
        }
        check("SELECT g, COUNT(u), MIN(u), MAX(u) FROM `/Root/uuids` GROUP BY g ORDER BY g", false);

        // Counting Uuid values is supported by column shards and must still be pushed down.
        check("SELECT g, COUNT(u), COUNT(required_u), COUNT(*) FROM `/Root/uuids` GROUP BY g ORDER BY g", true);
        check("SELECT COUNT(u), COUNT(required_u), COUNT(*) FROM `/Root/uuids`", true);
    }

    // With keys, column shards return the sum of a Float column as Double, while the plan reads it as Float: with debug
    // checks the compute task aborts the process ("Bad datum type: array[float] expected, array[double] got"), without
    // them the query returns wrong values. So SUM of Float with keys, and AVG of Float with keys when the read program
    // cannot cast its input to Double, stay in compute.
    Y_UNIT_TEST_TWIN(GroupedFloatSumsDoNotAbort, ScalarApply) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetEnableOlapScalarApply(ScalarApply);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        {
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            const auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/floats` (
                    id Uint64 NOT NULL, k Int32, f Float,
                    PRIMARY KEY (id)
                ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            // In Float, 2^24 + 1 rounds back to 2^24, so a Float sum differs from a Double one.
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (ui64 id = 1; id <= 12; ++id) {
                rows.AddListItem().BeginStruct().AddMember("id").Uint64(id).AddMember("k").OptionalInt32(id % 2)
                    .AddMember("f").OptionalFloat(id <= 2 ? 16777216.f : 1.f).EndStruct();
            }
            rows.EndList();
            const auto result = kikimr.GetTableClient().BulkUpsert("/Root/floats", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto queryClient = kikimr.GetQueryClient();
        const auto run = [&](const TString& query) {
            const auto result = queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            return std::make_pair(TString{*result.GetStats()->GetAst()}, FormatResultSetYson(result.GetResultSet(0)));
        };
        const TString pushdown = R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; )";
        // The read program casts the input of AVG to Double only with scalar apply, and then column shards may sum it.
        for (const auto& [query, pushed] : std::vector<std::pair<TString, bool>>{
                 {"SELECT k, SUM(f) AS s FROM `/Root/floats` GROUP BY k ORDER BY k", false},
                 {"SELECT k, AVG(f) AS a FROM `/Root/floats` GROUP BY k ORDER BY k", ScalarApply}}) {
            const auto [ast, rows] = run(pushdown + query);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("TKqpOlapAgg"), pushed, query << ", AST: " << ast);
            CompareYson(run(query).second, rows);
        }
    }
}


} // namespace NKqp
} // namespace NKikimr
