#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>
#include <ydb/core/kqp/ut/olap/helpers/test_case.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/query_id.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/settings.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>
#include <ydb/core/kqp/opt/rbo/kqp_plan_conversion_utils.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_test_helpers.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace_output.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/plan2svg/plan2svg.h>
#include <yql/essentials/core/pg_settings/guc_settings.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>
#include <yql/essentials/parser/pg_wrapper/interface/codec.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <ydb/public/lib/ut_helpers/ut_helpers_query.h>
#include <ydb/public/lib/ydb_cli/common/format.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>
#include <library/cpp/xml/document/xml-document.h>

#include <util/string/split.h>

#include <algorithm>
#include <array>
#include <ctime>
#include <limits>
#include <optional>
#include <regex>
#include <fstream>
#include <utility>

// These headers import NKikimr::NKqp into the global namespace, so include them last
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_aggregation_builder.h>
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_join_builder.h>

#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_plan_helpers.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_workload_helpers.h>

namespace NKikimr::NKqp {
namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;
using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYql::NNodes;
using namespace NStat;
using namespace NKikimr::NKqp::NYqlTests;

bool GetBoolField(const NJson::TJsonValue& node, const TString& fieldName) {
    const auto& map = node.GetMapSafe();
    const auto field = map.find(fieldName);
    UNIT_ASSERT_C(field != map.end() && field->second.IsBoolean(), fieldName);
    return field->second.GetBoolean();
}

const NJson::TJsonValue* FindOperatorByNamePrefix(const NJson::TJsonValue& planNode, const TString& namePrefix) {
    if (!planNode.IsMap()) {
        return nullptr;
    }

    const auto& planMap = planNode.GetMapSafe();
    if (auto operators = planMap.find("Operators"); operators != planMap.end()) {
        for (const auto& opNode : operators->second.GetArraySafe()) {
            const auto& op = opNode.GetMapSafe();
            const auto name = op.find("Name");
            if (name != op.end() && name->second.IsString() && name->second.GetStringSafe().StartsWith(namePrefix)) {
                return &opNode;
            }
        }
    }

    if (auto plans = planMap.find("Plans"); plans != planMap.end()) {
        for (const auto& child : plans->second.GetArraySafe()) {
            if (const auto* op = FindOperatorByNamePrefix(child, namePrefix)) {
                return op;
            }
        }
    }

    return nullptr;
}

void CollectOperatorIds(const NJson::TJsonValue& planNode, THashSet<i64>& operatorIds) {
    if (!planNode.IsMap()) {
        return;
    }

    const auto& planMap = planNode.GetMapSafe();
    if (auto operators = planMap.find("Operators"); operators != planMap.end()) {
        for (const auto& operatorNode : operators->second.GetArraySafe()) {
            const auto& operatorMap = operatorNode.GetMapSafe();
            if (auto operatorId = operatorMap.find("OperatorId"); operatorId != operatorMap.end()) {
                operatorIds.insert(operatorId->second.GetIntegerSafe());
            }
        }
    }

    if (auto plans = planMap.find("Plans"); plans != planMap.end()) {
        for (const auto& child : plans->second.GetArraySafe()) {
            CollectOperatorIds(child, operatorIds);
        }
    }
}

TString ExecuteExplainAnalyze(NYdb::NQuery::TSession& session, const TString& query) {
    auto result = session.ExecuteQuery(
        query,
        NYdb::NQuery::TTxControl::NoTx(),
        NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)
    ).ExtractValueSync();

    result.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
    auto plan = TString{*result.GetStats()->GetPlan()};
    UNIT_ASSERT_C(!plan.Contains("\"RuntimeStatsType\""), plan);
    UNIT_ASSERT_C(!plan.Contains("\"UseStageStats\""), plan);
    PrintPlan(plan, /*analyzeMode=*/true);
    return plan;
}

NJson::TJsonValue GetRboAnalyzeSimplifiedPlan(const TString& txPlan) {
    NKqpProto::TKqpStatsQuery queryStats;
    return GetSimplifiedPlan(SerializeRBOAnalyzePlan(TVector<const TString>{txPlan}, queryStats));
}

const NJson::TJsonValue& FindRequiredOperatorByStringField(
    const NJson::TJsonValue& plan,
    const TString& fieldName,
    const TString& fieldValue)
{
    const auto* op = FindOperatorByStringField(plan, fieldName, fieldValue);
    UNIT_ASSERT_C(op, plan);
    return *op;
}

void AssertRboCpuValues(
    const NJson::TJsonValue& op,
    double expectedSelfCpu,
    double expectedCpu,
    const NJson::TJsonValue& plan)
{
    UNIT_ASSERT_VALUES_EQUAL_C(op.GetMapSafe().at("A-SelfCpu").GetDoubleSafe(), expectedSelfCpu, plan);
    UNIT_ASSERT_VALUES_EQUAL_C(op.GetMapSafe().at("A-Cpu").GetDoubleSafe(), expectedCpu, plan);
}

void AssertNoRboCpuValues(const NJson::TJsonValue& op, const NJson::TJsonValue& plan) {
    UNIT_ASSERT_C(!op.GetMapSafe().contains("A-SelfCpu"), plan);
    UNIT_ASSERT_C(!op.GetMapSafe().contains("A-Cpu"), plan);
}

void BulkUpsertExplainPlanTestRows(TKikimrRunner& kikimr) {
    auto db = kikimr.GetTableClient();

    NYdb::TValueBuilder rows;
    rows.BeginList();
    for (i64 i = 1; i <= 12; ++i) {
        rows.AddListItem()
            .BeginStruct()
            .AddMember("a").Int64(i)
            .AddMember("b").Int64(i * 10)
            .AddMember("c").Int64(i * 100)
            .EndStruct();
    }
    rows.EndList();

    auto result = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void CreateOriginalRowsHintTables(TKikimrRunner& kikimr) {
    auto db = kikimr.GetTableClient();
    auto sessionResult = db.CreateSession().GetValueSync();
    UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
    auto session = sessionResult.GetSession();
    auto result = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/R` (
            id Int64 NOT NULL,
            primary key(id)
        ) WITH (STORE = column);

        CREATE TABLE `/Root/S` (
            id Int64 NOT NULL,
            primary key(id)
        ) WITH (STORE = column);

        CREATE TABLE `/Root/T` (
            id Int64 NOT NULL,
            primary key(id)
        ) WITH (STORE = column);
    )").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

NKikimrConfig::TAppConfig CreateExpressionPrintingTestAppConfig() {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    appConfig.MutableTableServiceConfig()->SetUseBlockHashJoin(true);
    appConfig.MutableTableServiceConfig()->SetEnableBlockHashJoinMark(true);
    DisableRowTableDmlFallbacks(*appConfig.MutableTableServiceConfig());
    return appConfig;
}

void CreateExpressionPrintingTestTables(TKikimrRunner& kikimr) {
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();
    auto result = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/foo` (
            id Int64 NOT NULL,
            b Int64,
            primary key(id)
        );

        CREATE TABLE `/Root/bar` (
            id Int64 NOT NULL,
            c Int64,
            primary key(id)
        );

        CREATE TABLE `/Root/baz` (
            id Int64 NOT NULL,
            b Int64,
            c Int64,
            s Utf8,
            d Date,
            primary key(id)
        );
    )").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

class TExpressionPrintingTestContext {
public:
    TExpressionPrintingTestContext()
        : AppConfig(CreateExpressionPrintingTestAppConfig())
        , Kikimr(NKqp::TKikimrSettings(AppConfig).SetWithSampleTables(false))
        , Session(CreateSession())
    {
    }

    NYdb::NQuery::TSession& GetSession() {
        return Session;
    }

private:
    NYdb::NQuery::TSession CreateSession() {
        CreateExpressionPrintingTestTables(Kikimr);
        return CreateQuerySession(Kikimr);
    }

private:
    NKikimrConfig::TAppConfig AppConfig;
    TKikimrRunner Kikimr;
    NYdb::NQuery::TSession Session;
};

} // namespace

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYqlTests;

Y_UNIT_TEST_SUITE(KqpRboYql) {
    Y_UNIT_TEST_TWIN(ExplainPreservesResourcePool, Analyze) {
        for (bool compilerOptimizations : {false, true}) {
            auto config = CreateExplainPlanTestAppConfig();
            config.MutableTableServiceConfig()->SetEnableCompilerOptimizations(compilerOptimizations);
            config.MutableFeatureFlags()->SetEnableResourcePools(true);
            TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
            auto session = CreateQuerySession(kikimr);
            const auto created = session.ExecuteQuery(
                "CREATE RESOURCE POOL explain_pool WITH (concurrent_query_limit = 1);",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

            auto settings = NYdb::NQuery::TExecuteQuerySettings().ResourcePool("explain_pool");
            if constexpr (Analyze) {
                settings.StatsMode(NYdb::NQuery::EStatsMode::Full);
            } else {
                settings.ExecMode(NYdb::NQuery::EExecMode::Explain);
            }
            const auto result = session.ExecuteQuery("SELECT 1;", NYdb::NQuery::TTxControl::NoTx(), settings).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
            NJson::TJsonValue plan;
            UNIT_ASSERT(NJson::ReadJsonTree(TString(*result.GetStats()->GetPlan()), &plan, true));
            UNIT_ASSERT_VALUES_EQUAL(plan["Plan"]["Stats"]["ResourcePoolId"].GetStringSafe(), "explain_pool");
            UNIT_ASSERT(plan["tables"].IsArray());
            UNIT_ASSERT(plan["tables"].GetArraySafe().empty());
        }
    }

    Y_UNIT_TEST_TWIN(ExplainPreservesVolatileExpression, PhysicalStagePeephole) {
        for (bool compilerOptimizations : {false, true}) {
            auto config = CreateExplainPlanTestAppConfig();
            config.MutableTableServiceConfig()->SetEnableCompilerOptimizations(compilerOptimizations);
            config.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
            TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
            auto session = CreateQuerySession(kikimr);
            // The volatile value keeps this check out of constant folding. It must
            // fail during execution, while EXPLAIN only constructs the plan.
            const TString query = "SELECT Ensure(RandomNumber(1), false, 'literal execution') AS value;";
            const auto explained = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
            UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetPlan());
            UNIT_ASSERT(!explained.GetStats()->GetPlan()->empty());

            const auto executed = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT(!executed.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(executed.GetIssues().ToString(), "literal execution");
        }
    }

    Y_UNIT_TEST_TWIN(ExplainTableSummaryMatchesLegacy, CompilerOptimizations) {
        const TVector<TString> queries = {
            "SELECT 1;",
            "SELECT a, b FROM `/Root/row_table`;",
            "SELECT a, b FROM `/Root/column_table`;",
            "SELECT a, b FROM `/Root/row_table` WHERE a > 5 ORDER BY a DESC LIMIT 3;",
            "SELECT a, b FROM `/Root/row_table` WHERE a = 5;",
            "SELECT a, b FROM `/Root/row_table` VIEW by_b WHERE b = 5;",
            "UPSERT INTO `/Root/column_table` (a, b) VALUES (1, 2);",
        };
        TVector<NJson::TJsonValue> legacyTables;
        for (const bool newRbo : {false, true}) {
            auto appConfig = CreateExplainPlanTestAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableCompilerOptimizations(CompilerOptimizations);
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(newRbo);
            TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto schemeSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto result = schemeSession.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/row_table` (
                    a Int64 NOT NULL, b Int64, PRIMARY KEY (a), INDEX by_b GLOBAL ON (b)
                );
                CREATE TABLE `/Root/column_table` (
                    a Int64 NOT NULL, b Int64, PRIMARY KEY (a)
                ) WITH (STORE = column);
            )").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto session = CreateQuerySession(kikimr);
            for (size_t i = 0; i < queries.size(); ++i) {
                NJson::TJsonValue plan;
                UNIT_ASSERT(NJson::ReadJsonTree(ExecuteExplain(session, queries[i]), &plan, true));
                UNIT_ASSERT_C(plan.Has("tables"), queries[i]);
                const auto& tables = plan["tables"];
                UNIT_ASSERT_VALUES_EQUAL_C(tables.GetArraySafe().empty(), i == 0, queries[i]);
                if (newRbo) {
                    UNIT_ASSERT_VALUES_EQUAL_C(tables, legacyTables[i], queries[i]);
                    NJson::TJsonValue analyze;
                    UNIT_ASSERT(NJson::ReadJsonTree(ExecuteExplainAnalyze(session, queries[i]), &analyze, true));
                    UNIT_ASSERT_VALUES_EQUAL_C(analyze["tables"], tables, queries[i]);
                } else {
                    legacyTables.push_back(tables);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(ExplainComputedRangeSummary, CompilerOptimizations) {
        auto config = CreateExplainPlanTestAppConfig();
        config.MutableTableServiceConfig()->SetEnableCompilerOptimizations(CompilerOptimizations);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
        auto schemeSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto schema = schemeSession.ExecuteSchemeQuery(R"(
            CREATE TABLE numbers (Key Uint64 NOT NULL, PRIMARY KEY (Key));
            CREATE TABLE strings (Key Utf8, PRIMARY KEY (Key));
            CREATE TABLE column_table (Key Uint64 NOT NULL, PRIMARY KEY (Key)) WITH (STORE = column);
        )").ExtractValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        auto session = CreateQuerySession(kikimr);

        const auto explain = [&](const TString& query) {
            NJson::TJsonValue plan;
            UNIT_ASSERT(NJson::ReadJsonTree(ExecuteExplain(session, query), &plan, true));
            return plan;
        };
        const auto check = [](const NJson::TJsonValue& plan, const TString& path, const TVector<TString>& bounds) {
            const auto table = FindPlanNodeByKv(plan["tables"], "name", path);
            UNIT_ASSERT_C(table.IsDefined(), plan);
            const auto& reads = table["reads"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL_C(reads.size(), 1, plan);
            const auto& read = reads.front();
            UNIT_ASSERT_VALUES_EQUAL_C(read["type"], "Scan", plan);
            const auto& op = FindRequiredOperatorByStringField(plan["SimplifiedPlan"], "Path", path);
            UNIT_ASSERT_VALUES_EQUAL_C(op["Name"], "TableRangeScan", plan);
            if (bounds.empty()) {
                UNIT_ASSERT_C(op.Has("ReadRangesExpression"), plan);
                UNIT_ASSERT_C(!read.Has("scan_by"), plan);
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(op["ReadRanges"].GetArraySafe().size(), bounds.size(), plan);
            // With compiler optimizations, EXPLAIN skips execution of literal transactions.
            if (!CompilerOptimizations || read.Has("scan_by")) {
                const auto& scanBy = read["scan_by"].GetArraySafe();
                UNIT_ASSERT_VALUES_EQUAL_C(scanBy.size(), bounds.size(), plan);
                for (size_t i = 0; i < bounds.size(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C(scanBy[i], bounds[i], plan);
                }
            }
        };

        // The two reads bind different results of a single transaction.
        const auto plan = explain(R"(
            SELECT 1 AS x FROM numbers WHERE Key IN (101, 103, 201, 203, 301, 101)
            UNION ALL
            SELECT 1 AS x FROM strings WHERE Key LIKE "SomeString%";
        )");
        check(plan, "/Root/numbers",
              {"Key [101, 101]", "Key [103, 103]", "Key [201, 201]", "Key [203, 203]", "Key [301, 301]"});
        check(plan, "/Root/strings", {"Key [SomeString, SomeStrinh)"});
        check(explain("SELECT * FROM column_table WHERE Key IN (1, 7);"), "/Root/column_table", {"Key [1, 1]", "Key [7, 7]"});
        check(explain("DECLARE $keys AS List<Uint64>; SELECT * FROM numbers WHERE Key IN $keys;"), "/Root/numbers", {});

        const auto fullScan = explain("SELECT * FROM numbers;");
        UNIT_ASSERT_VALUES_EQUAL_C(fullScan["tables"][0]["reads"][0]["type"], "FullScan", fullScan);
        for (const auto& query : {
                "SELECT * FROM numbers WHERE true AND true;",
                "SELECT * FROM column_table WHERE true;",
                "SELECT * FROM column_table WHERE 1 + 1 = 2;",
            }) {
            const auto plan = explain(query);
            UNIT_ASSERT_VALUES_EQUAL_C(plan["tables"][0]["reads"][0]["type"], "FullScan", plan);
            UNIT_ASSERT_C(!FindOperatorByStringField(plan["SimplifiedPlan"], "Name", "Filter"), plan);
        }
    }

    Y_UNIT_TEST_TWIN(ExplainPlanRenderers, NewRbo) {
        using NYdb::NConsoleClient::EDataFormat;
        using NYdb::NConsoleClient::TQueryPlanPrinter;

        auto appConfig = CreateExplainPlanTestAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        // FIXME: Remove these zero-statistics overrides once missing table statistics are handled properly.
        NKikimrKqp::TKqpSetting statistics;
        statistics.SetName("OptOverrideStatistics");
        statistics.SetValue(R"({
            "/Root/t1": {"n_rows": 0, "byte_size": 0},
            "/Root/t2": {"n_rows": 0, "byte_size": 0}
        })");
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetKqpSettings({statistics}));
        CreateExplainPlanTestTables(kikimr);
        BulkUpsertExplainPlanTestRows(kikimr);
        auto session = CreateQuerySession(kikimr);

        const TVector<TString> queries = {
            "SELECT a, b FROM `/Root/t1` WHERE a > 5 ORDER BY b DESC, a ASC LIMIT 5;",
            "SELECT b, COUNT(DISTINCT a) AS n, SUM(a) AS s FROM `/Root/t1` GROUP BY b ORDER BY b;",
            "SELECT a, SUM(b) OVER (PARTITION BY c ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM `/Root/t1`;",
            "SELECT a FROM `/Root/t1` UNION ALL SELECT a FROM `/Root/t2`;",
        };
        for (const auto& query : queries) {
            for (const bool analyze : {false, true}) {
                const TString plan = analyze ? ExecuteExplainAnalyze(session, query) : ExecuteExplain(session, query);
                NJson::TJsonValue original;
                UNIT_ASSERT(NJson::ReadJsonTree(plan, &original));

                for (const auto format : {EDataFormat::Pretty, EDataFormat::PrettyTable,
                    EDataFormat::JsonUnicode, EDataFormat::JsonBase64, EDataFormat::JsonBase64Simplify,
                    EDataFormat::Svg})
                {
                    TStringStream output;
                    TQueryPlanPrinter(format, analyze, output).Print(plan);
                    if (format == EDataFormat::Svg) {
                        UNIT_ASSERT_C(output.Str().StartsWith("<svg"), query);
                        UNIT_ASSERT_C(output.Str().Contains("t1"), query);
                        NXml::TDocument document(output.Str(), NXml::TDocument::String);
                        Y_UNUSED(document);
                    } else if (format == EDataFormat::Pretty || format == EDataFormat::PrettyTable) {
                        UNIT_ASSERT_C(output.Str().Contains("t1"), query);
                    } else {
                        NJson::TJsonValue printed;
                        UNIT_ASSERT_C(NJson::ReadJsonTree(output.Str(), &printed), query);
                        const auto& expected = format == EDataFormat::JsonBase64Simplify
                            ? original.GetMapSafe().at("SimplifiedPlan") : original;
                        UNIT_ASSERT_VALUES_EQUAL_C(printed, expected, query);
                    }
                }

                NPlan2Svg::TPlanVisualizer visualizer;
                visualizer.LoadPlans(plan, /*simplified=*/true);
                const auto svg = visualizer.PrintSvg();
                UNIT_ASSERT_C(svg.StartsWith("<svg"), query);
                UNIT_ASSERT_C(svg.Contains("t1"), query);
                NXml::TDocument document(svg, NXml::TDocument::String);
                Y_UNUSED(document);
            }
        }
    }

    Y_UNIT_TEST(ExplainAnalyze) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplainAnalyze(session, R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA ydb.OptimizerHints = 'JoinType(t1 t2 Shuffle)';
            select count(*)
            from `/Root/t1` as t1
            inner join `/Root/t2` as t2 on t1.a = t2.b;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* joinOp = FindOperatorByStringField(simplifiedPlan, "JoinKind", "Inner");
        UNIT_ASSERT_C(joinOp, plan);

        UNIT_ASSERT_C(!GetStringField(*joinOp, "JoinAlgo").empty(), plan);
        const auto condition = GetStringField(*joinOp, "Condition");
        UNIT_ASSERT_C(condition.Contains("t1.a") && condition.Contains("t2.b") && condition.Contains(" = "), plan);

        const auto* hashShuffle = FindConnectionNode(simplifiedPlan, "HashShuffle");
        UNIT_ASSERT_C(hashShuffle, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*hashShuffle, "Node Type"), "HashShuffle", plan);
        UNIT_ASSERT_C(!GetStringField(*hashShuffle, "HashFunc").empty(), plan);
        const auto& hashShuffleMap = hashShuffle->GetMapSafe();
        UNIT_ASSERT_C(!hashShuffleMap.contains("OperatorId"), plan);
        UNIT_ASSERT_C(!hashShuffleMap.contains("Operators"), plan);
        UNIT_ASSERT_C(hashShuffleMap.contains("KeyColumns") && hashShuffleMap.at("KeyColumns").IsArray(), plan);
        UNIT_ASSERT_C(!hashShuffleMap.at("KeyColumns").GetArraySafe().empty(), plan);

        NJson::TJsonValue planJson;
        UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
        const auto* executionHashShuffle = FindConnectionNode(planJson.GetMapSafe().at("Plan"), "HashShuffle");
        UNIT_ASSERT_C(executionHashShuffle, plan);
        UNIT_ASSERT_C(executionHashShuffle->GetMapSafe().contains("KeyColumns"), plan);
        UNIT_ASSERT_C(executionHashShuffle->GetMapSafe().contains("HashFunc"), plan);
    }

    Y_UNIT_TEST(ExplainJoin) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA ydb.OptimizerHints = 'JoinType(t1 t2 Shuffle)';
            select count(*)
            from `/Root/t1` as t1
            inner join `/Root/t2` as t2 on t1.a = t2.b;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* joinOp = FindOperatorByStringField(simplifiedPlan, "JoinKind", "Inner");
        UNIT_ASSERT_C(joinOp, plan);

        UNIT_ASSERT_C(!GetStringField(*joinOp, "JoinAlgo").empty(), plan);
        const auto condition = GetStringField(*joinOp, "Condition");
        UNIT_ASSERT_C(condition.Contains("t1.a") && condition.Contains("t2.b") && condition.Contains(" = "), plan);
    }

    Y_UNIT_TEST(ExplainReadRowsHints) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA ydb.OptimizerHints = '
                Rows(left_alias # 123)
                Rows(t2 # 456)
            ';
            select left_alias.a, right_alias.b
            from `/Root/t1` as left_alias
            inner join `/Root/t2` as right_alias on left_alias.a = right_alias.b;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* leftRead = FindOperatorByStringField(simplifiedPlan, "Table", "t1");
        const auto* rightRead = FindOperatorByStringField(simplifiedPlan, "Table", "t2");

        UNIT_ASSERT_C(leftRead, plan);
        UNIT_ASSERT_C(rightRead, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(leftRead->GetMapSafe().at("E-Rows").GetDoubleSafe(), 123, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(rightRead->GetMapSafe().at("E-Rows").GetDoubleSafe(), 456, plan);
    }

    Y_UNIT_TEST(ExplainOriginalRowsHints) {
        TExplainPlanTestContext testContext;
        CreateOriginalRowsHintTables(testContext.GetKikimr());
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA ydb.OptimizerHints =
            '
                Rows(R # 20e8)
                Rows(T # 777)
                Rows(S # 30e8)
                Rows(R T # 1)
                Rows(R S # 10e8)
            ';
            SELECT * FROM
                `/Root/R` AS R INNER JOIN `/Root/S` AS S on R.id = S.id
                    INNER JOIN `/Root/T` AS T on R.id = T.id;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* readR = FindOperatorByStringField(simplifiedPlan, "Table", "R");
        const auto* readS = FindOperatorByStringField(simplifiedPlan, "Table", "S");
        const auto* readT = FindOperatorByStringField(simplifiedPlan, "Table", "T");

        UNIT_ASSERT_C(readR, plan);
        UNIT_ASSERT_C(readS, plan);
        UNIT_ASSERT_C(readT, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(readR->GetMapSafe().at("E-Rows").GetDoubleSafe(), 2000000000, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(readS->GetMapSafe().at("E-Rows").GetDoubleSafe(), 3000000000, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(readT->GetMapSafe().at("E-Rows").GetDoubleSafe(), 777, plan);
    }

    Y_UNIT_TEST(ExplainOriginalRowsHintsOldRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateOriginalRowsHintTables(kikimr);
        auto session = CreateQuerySession(kikimr);
        auto plan = ExecuteExplain(session, R"(
            PRAGMA ydb.OptimizerHints =
            '
                Rows(R # 20e8)
                Rows(T # 777)
                Rows(S # 30e8)
                Rows(R T # 1)
                Rows(R S # 10e8)
            ';
            SELECT * FROM
                `/Root/R` AS R INNER JOIN `/Root/S` AS S on R.id = S.id
                    INNER JOIN `/Root/T` AS T on R.id = T.id;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* readR = FindOperatorByStringField(simplifiedPlan, "Table", "R");
        const auto* readS = FindOperatorByStringField(simplifiedPlan, "Table", "S");
        const auto* readT = FindOperatorByStringField(simplifiedPlan, "Table", "T");

        UNIT_ASSERT_C(readR, plan);
        UNIT_ASSERT_C(readS, plan);
        UNIT_ASSERT_C(readT, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readR, "E-Rows"), "2000000000", plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readS, "E-Rows"), "3000000000", plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readT, "E-Rows"), "777", plan);
    }

    Y_UNIT_TEST(ExplainTopSort) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto sortPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.a, t1.b
            from `/Root/t1` as t1
            order by t1.a desc, t1.b asc
            limit 5;
        )");
        const auto simplifiedSortPlan = GetSimplifiedPlan(sortPlan);
        const auto* topSortOp = FindOperatorByStringField(simplifiedSortPlan, "Name", "TopSort");
        UNIT_ASSERT_C(topSortOp, sortPlan);
        NJson::TJsonValue expectedSort;
        UNIT_ASSERT(NJson::ReadJsonTree(R"([
            {"Column":"t1.a","Ascending":false,"NullsFirst":true},
            {"Column":"t1.b","Ascending":true,"NullsFirst":true}
        ])", &expectedSort));
        UNIT_ASSERT_VALUES_EQUAL_C((*topSortOp)["TopSortBy"], expectedSort, sortPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*topSortOp, "Limit"), "5", sortPlan);

        const auto* mergeConnection = FindConnectionNode(simplifiedSortPlan, "Merge");
        UNIT_ASSERT_C(mergeConnection, sortPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*mergeConnection, "Node Type"), "Merge", sortPlan);
        UNIT_ASSERT_VALUES_EQUAL_C((*mergeConnection)["SortBy"], expectedSort, sortPlan);
        UNIT_ASSERT_VALUES_EQUAL_C((*mergeConnection)["SortColumns"], expectedSort, sortPlan);
    }

    Y_UNIT_TEST(ExplainReadPushdown) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto pushedReadPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.a, t1.b
            from `/Root/t1` as t1
            order by t1.a desc
            limit 5;
        )");
        NJson::TJsonValue planJson;
        UNIT_ASSERT_C(NJson::ReadJsonTree(pushedReadPlan, &planJson, true), pushedReadPlan);
        for (const auto* planField : {"Plan", "SimplifiedPlan"}) {
            const auto* readOp = FindOperatorByStringField(planJson.GetMapSafe().at(planField), "Table", "t1");
            UNIT_ASSERT_C(readOp, pushedReadPlan);
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readOp, "Path"), "/Root/t1", pushedReadPlan);
            for (const auto* field : {"E-Rows", "E-Size", "E-Cost"}) {
                UNIT_ASSERT_C((*readOp)[field].IsDouble() || (*readOp)[field].IsUInteger() || (*readOp)[field].IsInteger(), pushedReadPlan);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readOp, "Storage"), "Column", pushedReadPlan);
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readOp, "SortDirection"), "desc", pushedReadPlan);
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readOp, "Limit"), "5", pushedReadPlan);
            UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "a"), pushedReadPlan);
            UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "b"), pushedReadPlan);
            UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "Columns", "t1.a"), pushedReadPlan);
            UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "Columns", "t1.b"), pushedReadPlan);
            UNIT_ASSERT_VALUES_EQUAL_C(readOp->GetMapSafe().at("Columns").GetArraySafe().size(), 2, pushedReadPlan);
        }
    }

    Y_UNIT_TEST(ExplainRangePushdown) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            SELECT t1.a, t1.b FROM `/Root/t1` AS t1 WHERE t1.a > 5;
        )");
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* readOp = FindOperatorByStringField(simplifiedPlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(readOp, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*readOp, "Table"), "t1", plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRangesKeys", "a"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRanges", "({a: 5}, {a: +∞})"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "a"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "b"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "Columns", "t1.a"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "Columns", "t1.b"), plan);
        UNIT_ASSERT_C(!readOp->GetMapSafe().contains("Predicate"), plan);
        UNIT_ASSERT_C(!readOp->GetMapSafe().contains("ReadRangesPointPrefixLen"), plan);

        auto disjointPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            SELECT t1.a, t1.b FROM `/Root/t1` AS t1 WHERE t1.a < 5 OR t1.a >= 10;
        )");
        const auto simplifiedDisjointPlan = GetSimplifiedPlan(disjointPlan);
        const auto* disjointReadOp = FindOperatorByStringField(simplifiedDisjointPlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(disjointReadOp, disjointPlan);
        // Two ranges are not a literal range, so they are computed from the ranges expression.
        UNIT_ASSERT_VALUES_EQUAL_C(disjointReadOp->GetMapSafe().at("ReadRanges").GetArraySafe().size(), 2, disjointPlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*disjointReadOp, "ReadRanges", "({a: -∞}, {a: 5})"), disjointPlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*disjointReadOp, "ReadRanges", "[{a: 10}, {a: +∞})"), disjointPlan);
        UNIT_ASSERT_C(!disjointReadOp->GetMapSafe().contains("ReadRangesExpression"), disjointPlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*disjointReadOp, "ReadRangesKeys", "a"), disjointPlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*disjointReadOp, "ReadColumns", "b"), disjointPlan);
        UNIT_ASSERT_C(!disjointReadOp->GetMapSafe().contains("Predicate"), disjointPlan);
        UNIT_ASSERT_C(!disjointReadOp->GetMapSafe().contains("ReadRangesPointPrefixLen"), disjointPlan);

        // A parameter has no value at compile time, so the ranges are described by the structure of the expression.
        auto parameterPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            DECLARE $p AS Int64;
            SELECT t1.a, t1.b FROM `/Root/t1` AS t1 WHERE t1.a < $p OR t1.a >= 10;
        )");
        const auto simplifiedParameterPlan = GetSimplifiedPlan(parameterPlan);
        const auto* parameterReadOp = FindOperatorByStringField(simplifiedParameterPlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(parameterReadOp, parameterPlan);
        UNIT_ASSERT_C(!parameterReadOp->GetMapSafe().contains("ReadRanges"), parameterPlan);
        const auto expression = GetStringField(*parameterReadOp, "ReadRangesExpression");
        UNIT_ASSERT_C(expression.StartsWith("a ∈ ") && expression.Contains("$p") && expression.Contains("[10, +∞)"), parameterPlan);
    }

    Y_UNIT_TEST(ExplainRangeNonDeterministic) {
        TExplainPlanTestContext testContext;
        auto tableSession = testContext.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto schema = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/range_review` (a Int64 NOT NULL, PRIMARY KEY (a));
            CREATE TABLE `/Root/range_clock` (a Timestamp NOT NULL, PRIMARY KEY (a));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        const TStringBuf queries[] = {
            "SELECT * FROM `/Root/range_review` WHERE a < CAST(RandomNumber(1) % 1000000ul AS Int64) OR a = -1;",
            "SELECT * FROM `/Root/range_review` WHERE a < CAST(YQL::RandomNumber() % 1000000ul AS Int64) OR a = -1;",
            "SELECT * FROM `/Root/range_clock` WHERE a < CurrentUtcTimestamp() OR a = Timestamp('2000-01-01T00:00:00Z');",
        };
        for (const auto query : queries) {
            const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder() << "PRAGMA YqlSelect = 'force'; " << query);
            const auto simplified = GetSimplifiedPlan(plan);
            const auto* read = FindOperatorByStringField(simplified, "Name", "TableRangeScan");
            UNIT_ASSERT_C(read, plan);
            UNIT_ASSERT_C(!read->GetMapSafe().contains("ReadRanges"), query << ": " << plan);
            UNIT_ASSERT_C(read->GetMapSafe().contains("ReadRangesExpression"), query << ": " << plan);
        }
    }

    Y_UNIT_TEST(ExplainRangeEvaluationLimits) {
        TExplainPlanTestContext testContext;
        struct TCase {
            size_t Count;
            size_t Step;
            bool Evaluated;
        };
        // Adjacent inputs can merge below the display limit; disjoint outputs and oversized inputs fall back.
        for (const auto test : {TCase{256, 1, true}, TCase{257, 1, false}, TCase{21, 2, false}}) {
            TStringBuilder query;
            query << "PRAGMA YqlSelect = 'force'; SELECT * FROM `/Root/t1` WHERE a IN (";
            for (size_t i = 0; i < test.Count; ++i) {
                if (i) {
                    query << ',';
                }
                query << i * test.Step;
            }
            query << ");";
            const auto plan = ExecuteExplain(testContext.GetSession(), query);
            const auto simplified = GetSimplifiedPlan(plan);
            const auto* read = FindOperatorByStringField(simplified, "Name", "TableRangeScan");
            UNIT_ASSERT_C(read, plan);
            UNIT_ASSERT_VALUES_EQUAL_C(read->GetMapSafe().contains("ReadRanges"), test.Evaluated, plan);
            UNIT_ASSERT_VALUES_EQUAL_C(read->GetMapSafe().contains("ReadRangesExpression"), !test.Evaluated, plan);
            if (test.Evaluated) {
                UNIT_ASSERT_C(StringArrayFieldContains(*read, "ReadRanges", "[{a: 0}, {a: 256})"), plan);
            }
        }
    }

    // Exact expectations for every supported case from the range-display showcase.
    Y_UNIT_TEST(ExplainRangeDisplayShowcase) {
        TExplainPlanTestContext testContext;
        auto tableSession = testContext.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
        const std::pair<TStringBuf, TStringBuf> tables[] = {
            {"sc_row", "(a Int64 NOT NULL, b Int64 NOT NULL, c Int64, PRIMARY KEY (a, b))"},
            {"sc_col", "(a Int64 NOT NULL, b Int64 NOT NULL, c Int64, PRIMARY KEY (a, b)) WITH (STORE = column)"},
            {"sc_projection", "(a Int32 NOT NULL, b Int32 NOT NULL, c Int32, PRIMARY KEY (a, b))"},
            {"sc_triple", "(a Int32 NOT NULL, b Int32 NOT NULL, c Int32 NOT NULL, PRIMARY KEY (a, b, c))"},
            {"sc_idx", "(a Int64 NOT NULL, c Int64, PRIMARY KEY (a), INDEX idx GLOBAL ON (c))"},
            {"sc_nullable", "(k Int64, v Int64, PRIMARY KEY (k))"},
            {"sc_str", "(s String NOT NULL, v Int64, PRIMARY KEY (s))"},
            {"sc_utf8", "(u Utf8 NOT NULL, v Int64, PRIMARY KEY (u))"},
            {"sc_i8", "(k Int8 NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_u32", "(k Uint32 NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_dec", "(k Decimal(10, 2) NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_date", "(k Date NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_dt", "(k Datetime NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_ts", "(k Timestamp NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_interval", "(k Interval NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_uuid", "(k Uuid NOT NULL, v Int64, PRIMARY KEY (k))"},
            {"sc_bool", "(k Bool NOT NULL, v Int64, PRIMARY KEY (k))"},
        };
        for (const auto& [name, schema] : tables) {
            auto result = tableSession.ExecuteSchemeQuery(TStringBuilder() << "CREATE TABLE `/Root/" << name << "` " << schema << ";").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), name << ": " << result.GetIssues().ToString());
        }

        struct TCase {
            TStringBuf Title;
            TStringBuf Table;
            TStringBuf Query;
            TVector<TString> Ranges;
            TStringBuf Expression;
            bool FullScan = false;
        };
        const TCase cases[] = {
            {"Point on the whole key", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1 AND b = 10;", {"[{a: 1, b: 10}, {a: 1, b: 10}]"}},
            {"Range on the second key column", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1 AND b >= 10 AND b < 20;", {"[{a: 1, b: 10}, {a: 1, b: 20})"}},
            {"Key prefix", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1;", {"({a: 1, b: -∞}, {a: 1, b: +∞})"}},
            {"Greater than", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a > 5;", {"({a: 5, b: +∞}, {a: +∞, b: +∞})"}},
            {"Closed interval", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a >= 5 AND a <= 10;", {"({a: 5, b: -∞}, {a: 10, b: +∞})"}},
            {"BETWEEN", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a BETWEEN 5 AND 10;", {"({a: 5, b: -∞}, {a: 10, b: +∞})"}},
            {"Disjoint ranges from OR", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a < 5 OR a >= 10;", {"({a: -∞, b: -∞}, {a: 5, b: -∞})", "({a: 10, b: -∞}, {a: +∞, b: +∞})"}},
            {"Not equal", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a != 5;", {"({a: -∞, b: -∞}, {a: 5, b: -∞})", "({a: 5, b: +∞}, {a: +∞, b: +∞})"}},
            {"IN", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2, 3);", {"({a: 1, b: -∞}, {a: 4, b: -∞})"}},
            {"IN times a point", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2) AND b = 7;", {"[{a: 1, b: 7}, {a: 1, b: 7}]", "[{a: 2, b: 7}, {a: 2, b: 7}]"}},
            {"IN times BETWEEN", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2) AND b BETWEEN 10 AND 20;", {"[{a: 1, b: 10}, {a: 1, b: 20}]", "[{a: 2, b: 10}, {a: 2, b: 20}]"}},
            {"OR of composite conditions", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE (a = 1 AND b < 5) OR (a = 3 AND b >= 10);", {"({a: 1, b: -∞}, {a: 1, b: 5})", "[{a: 3, b: 10}, {a: 3, b: +∞})"}},
            {"Overlapping ranges merge", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a < 5 OR a < 7 OR a = 20;", {"({a: -∞, b: -∞}, {a: 7, b: -∞})", "({a: 20, b: -∞}, {a: 20, b: +∞})"}},
            {"A column after a range goes to the filter", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a > 1 AND b = 5;", {"({a: 1, b: +∞}, {a: +∞, b: +∞})"}},
            {"A non-key condition goes to the filter", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1 AND b > 5 AND c = 7;", {"({a: 1, b: 5}, {a: 1, b: +∞})"}},
            {"OR across key columns", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1 OR b = 2;", {}, "", true},
            {"Tuple IN in key order", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE (a, b) IN ((1, 10), (2, 20));", {"[{a: 1, b: 10}, {a: 1, b: 10}]", "[{a: 2, b: 20}, {a: 2, b: 20}]"}},
            {"Tuple IN in another order", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE (b, a) IN ((10, 1), (20, 2));", {"[{a: 1, b: 10}, {a: 1, b: 10}]", "[{a: 2, b: 20}, {a: 2, b: 20}]"}},
            {"IN with 15 values", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);", {"({a: 1, b: -∞}, {a: 16, b: -∞})"}},
            {"IN with 25 values merges to one range", "sc_row",
             "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25);", {"({a: 1, b: -∞}, {a: 26, b: -∞})"}},
            {"Product of IN lists: 24 inputs merge to three ranges", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2, 3) AND b IN (1, 2, 3, 4, 5, 6, 7, 8);", {"[{a: 1, b: 1}, {a: 1, b: 9})", "[{a: 2, b: 1}, {a: 2, b: 9})", "[{a: 3, b: 1}, {a: 3, b: 9})"}},

            {"Parameter: literal range", "sc_row", "DECLARE $a AS Int64; SELECT * FROM `/Root/sc_row` WHERE a = $a;", {"({a: $a, b: -∞}, {a: $a, b: +∞})"}},
            {"Parameters: literal interval", "sc_row", "DECLARE $lo AS Int64; DECLARE $hi AS Int64; SELECT * FROM `/Root/sc_row` WHERE a >= $lo AND a < $hi;", {"({a: $lo, b: -∞}, {a: $hi, b: -∞})"}},
            {"Parameter in a multi-range read", "sc_row", "DECLARE $hi AS Int64; SELECT * FROM `/Root/sc_row` WHERE a IN (1, 2) AND b >= 10 AND b < $hi;", {}, "a ∈ {1, 2} × b ∈ [10, $hi)"},
            {"Parameter in OR", "sc_row", "DECLARE $p AS Int64; SELECT * FROM `/Root/sc_row` WHERE a < $p OR a >= 10;", {}, "a ∈ (-∞, $p) ∪ [10, +∞)"},
            {"IN over a list parameter", "sc_row", "DECLARE $list AS List<Int64>; SELECT * FROM `/Root/sc_row` WHERE a IN $list;", {}, "in_ranges(a, $list, limit=10000)"},
            {"Tuple IN over a parameter", "sc_row", "DECLARE $pairs AS List<Tuple<Int64, Int64>>; SELECT * FROM `/Root/sc_row` WHERE (a, b) IN $pairs;", {}, "in_ranges((a, b), $pairs, limit=10000)"},
            {"Tuple IN over a parameter in another order", "sc_row", "DECLARE $pairs AS List<Tuple<Int64, Int64>>; SELECT * FROM `/Root/sc_row` WHERE (b, a) IN $pairs;", {}, "in_ranges((b, a), $pairs, limit=10000)"},
            {"IN over a transformed list parameter", "sc_row", "DECLARE $list AS List<Int64>; SELECT * FROM `/Root/sc_row` WHERE a IN ListTake($list, 1);", {}, "in_ranges(a, Take($list, 1), limit=10000)"},
            {"Condition that does not depend on the row", "sc_row", "DECLARE $flag AS Bool; SELECT * FROM `/Root/sc_row` WHERE a = 1 OR $flag;", {}, "a ∈ {1} ∪ if($flag, a ∈ (-∞, +∞), ∅)"},

            {"Fraction on an integer key: equal", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a = 1.5;", {}, "a ∈ {1.5}"},
            {"Fraction on an integer key: less", "sc_row", "SELECT * FROM `/Root/sc_row` WHERE a < 2.5;", {}, "", true},
            {"Value above Int8: less", "sc_i8", "SELECT * FROM `/Root/sc_i8` WHERE k < 300;", {"({k: -∞}, {k: 127}]"}},
            {"Value above Int8: greater", "sc_i8", "SELECT * FROM `/Root/sc_i8` WHERE k > 300;", {}},
            {"Value above Int8: equal", "sc_i8", "SELECT * FROM `/Root/sc_i8` WHERE k = 300;", {}},
            {"Value above Int8: not equal", "sc_i8", "SELECT * FROM `/Root/sc_i8` WHERE k != 300;", {"({k: -∞}, {k: +∞})"}},
            {"Uint32 key", "sc_u32", "SELECT * FROM `/Root/sc_u32` WHERE k > 4000000000;", {"({k: 4000000000}, {k: +∞})"}},

            {"Nullable key: less", "sc_nullable", "SELECT * FROM `/Root/sc_nullable` WHERE k < 5;", {"({k: NULL}, {k: 5})"}},
            {"Nullable key: IS NULL", "sc_nullable", "SELECT * FROM `/Root/sc_nullable` WHERE k IS NULL;", {"[{k: NULL}, {k: NULL}]"}},
            {"Nullable key: IS NOT NULL", "sc_nullable", "SELECT * FROM `/Root/sc_nullable` WHERE k IS NOT NULL;", {"({k: NULL}, {k: +∞})"}},
            {"Nullable key: value or NULL", "sc_nullable", "SELECT * FROM `/Root/sc_nullable` WHERE k = 5 OR k IS NULL;", {"[{k: NULL}, {k: NULL}]", "[{k: 5}, {k: 5}]"}},

            {"String: point", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE s = 'abc';", {"[{s: \"abc\"}, {s: \"abc\"}]"}},
            {"String: interval", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE s >= 'abc' AND s < 'abd';", {"[{s: \"abc\"}, {s: \"abd\"})"}},
            {"String: StartsWith", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE StartsWith(s, 'ab');", {"[{s: \"ab\"}, {s: \"ac\"})"}},
            {"String: LIKE prefix", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE s LIKE 'ab%';", {"[{s: \"ab\"}, {s: \"ac\"})"}},
            {"String: NOT StartsWith", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE NOT StartsWith(s, 'ab');", {"({s: -∞}, {s: \"ab\"})", "[{s: \"ac\"}, {s: +∞})"}},
            {"String: StartsWith a parameter", "sc_str", "DECLARE $p AS String; SELECT * FROM `/Root/sc_str` WHERE StartsWith(s, $p);", {}, "s ∈ StartsWith($p)"},
            {"String: quotes and separators", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE s = 'a\"b, c: 1';", {"[{s: \"a\\\"b, c: 1\"}, {s: \"a\\\"b, c: 1\"}]"}},
            {"String: non-UTF-8 bytes", "sc_str", "SELECT * FROM `/Root/sc_str` WHERE s = '\\xff\\xfe';", {"[{s: \"\\xFF\\xFE\"}, {s: \"\\xFF\\xFE\"}]"}},
            {"Utf8: StartsWith", "sc_utf8", "SELECT * FROM `/Root/sc_utf8` WHERE StartsWith(u, 'при');", {"[{u: \"при\"}, {u: \"прй\"})"}},


            {"Decimal key", "sc_dec", "SELECT * FROM `/Root/sc_dec` WHERE k < Decimal('1.5', 10, 2);", {"({k: -∞}, {k: 1.5})"}},
            {"Date key: month", "sc_date", "SELECT * FROM `/Root/sc_date` WHERE k >= Date('2024-01-01') AND k < Date('2024-02-01');", {"[{k: 2024-01-01}, {k: 2024-02-01})"}},
            {"Date key: point", "sc_date", "SELECT * FROM `/Root/sc_date` WHERE k = Date('2024-01-01');", {"[{k: 2024-01-01}, {k: 2024-01-01}]"}},
            {"Datetime key", "sc_dt", "SELECT * FROM `/Root/sc_dt` WHERE k BETWEEN Datetime('2024-01-01T00:00:00Z') AND Datetime('2024-01-02T00:00:00Z');", {"[{k: 2024-01-01T00:00:00Z}, {k: 2024-01-02T00:00:00Z}]"}},
            {"Timestamp key", "sc_ts", "SELECT * FROM `/Root/sc_ts` WHERE k >= Timestamp('2024-01-01T00:00:00Z');", {"[{k: 2024-01-01T00:00:00.000000Z}, {k: +∞})"}},
            {"Interval key", "sc_interval", "SELECT * FROM `/Root/sc_interval` WHERE k > Interval('PT1H');", {"({k: 3600000000}, {k: +∞})"}},
            {"Uuid key: point", "sc_uuid", "SELECT * FROM `/Root/sc_uuid` WHERE k = Uuid('00112233-4455-6677-8899-aabbccddeeff');", {"[{k: 00112233-4455-6677-8899-aabbccddeeff}, {k: 00112233-4455-6677-8899-aabbccddeeff}]"}},
            {"Uuid key: two points", "sc_uuid",
             "SELECT * FROM `/Root/sc_uuid` WHERE k IN (Uuid('00112233-4455-6677-8899-aabbccddeeff'), Uuid('ffeeddcc-bbaa-9988-7766-554433221100'));", {"[{k: 00112233-4455-6677-8899-aabbccddeeff}, {k: 00112233-4455-6677-8899-aabbccddeeff}]", "[{k: ffeeddcc-bbaa-9988-7766-554433221100}, {k: ffeeddcc-bbaa-9988-7766-554433221100}]"}},
            {"Bool key", "sc_bool", "SELECT * FROM `/Root/sc_bool` WHERE k = true;", {"[{k: true}, {k: true}]"}},

            {"Column table: OR of composite conditions", "sc_col", "SELECT * FROM `/Root/sc_col` WHERE ((a = 1 AND b < 5) OR (a = 3 AND b >= 10)) AND c = 7;", {"({a: 1, b: -∞}, {a: 1, b: 5})", "[{a: 3, b: 10}, {a: 3, b: +∞})"}},
            {"Column table: IN times a point", "sc_col", "SELECT * FROM `/Root/sc_col` WHERE a IN (1, 2) AND b = 7;", {"[{a: 1, b: 7}, {a: 1, b: 7}]", "[{a: 2, b: 7}, {a: 2, b: 7}]"}},
            {"Column table: parameter", "sc_col", "DECLARE $hi AS Int64; SELECT * FROM `/Root/sc_col` WHERE a IN (1, 2) AND b < $hi;", {}, "a ∈ {1, 2} × b ∈ (-∞, $hi)"},
            {"True conjuncts leave the first key unrestricted", "sc_col",
             "DECLARE $ids AS List<Int64>; SELECT * FROM `/Root/sc_col` WHERE true AND (b IN $ids AND true);", {}, {}, true},
            {"Outer true filter preserves the tuple bound", "sc_col",
             "DECLARE $lo AS Int64; DECLARE $ids AS List<Int64>; SELECT * FROM (SELECT * FROM `/Root/sc_col` WHERE (a, b) > ($lo, 0) AND b IN $ids) WHERE true;",
             {"({a: $lo, b: 0}, {a: +∞, b: +∞})"}},

            {"Secondary index: point", "sc_idx", "SELECT * FROM `/Root/sc_idx` WHERE c = 5;", {"({c: 5, a: -∞}, {c: 5, a: +∞})"}},
            {"Secondary index: IN", "sc_idx", "SELECT * FROM `/Root/sc_idx` WHERE c IN (1, 2);", {"({c: 1, a: -∞}, {c: 3, a: -∞})"}},
            {"Secondary index: range", "sc_idx", "SELECT a FROM `/Root/sc_idx` WHERE c > 5 AND c < 10;", {"({c: 5, a: +∞}, {c: 10, a: -∞})"}},
            {"Tuple IN projects away a non-key column", "sc_projection", "DECLARE $triples AS List<Tuple<Int32, Int32, Int32>>; SELECT * FROM `/Root/sc_projection` WHERE (a, b, c) IN $triples;", {}, "in_ranges((a, b), project($triples, 0, 1), limit=10000)"},
            {"Tuple IN projects reordered columns", "sc_projection", "DECLARE $triples AS List<Tuple<Int32, Int32, Int32>>; SELECT * FROM `/Root/sc_projection` WHERE (c, a, b) IN $triples;", {}, "in_ranges((a, b), project($triples, 1, 2), limit=10000)"},
            {"Tuple IN projects a repeated column", "sc_projection", "DECLARE $triples AS List<Tuple<Int32, Int32, Int32>>; SELECT * FROM `/Root/sc_projection` WHERE (a, a, b) IN $triples;", {}, "in_ranges((a, b), project($triples, 0, 2), limit=10000)"},
            {"Tuple IN on three key columns", "sc_triple", "DECLARE $triples AS List<Tuple<Int32, Int32, Int32>>; SELECT * FROM `/Root/sc_triple` WHERE (a, b, c) IN $triples;", {}, "in_ranges((a, b, c), $triples, limit=10000)"},
            {"Computed parameter bound", "sc_row", "DECLARE $p AS Int64; SELECT * FROM `/Root/sc_row` WHERE a > $p + 1;", {}, "a ∈ ($p + 1, +∞)"},
            {"Runtime IN with a constrained suffix", "sc_row", "DECLARE $list AS List<Int64>; SELECT * FROM `/Root/sc_row` WHERE a IN $list AND b = 7;", {}, "range_product(in_ranges(a, $list, limit=10000), b ∈ {7}, limit=10000)"},
            {"Product of runtime IN lists", "sc_row", "DECLARE $xs AS List<Int64>; DECLARE $ys AS List<Int64>; SELECT * FROM `/Root/sc_row` WHERE a IN $xs AND b IN $ys;", {}, "range_product(in_ranges(a, $xs, limit=10000), in_ranges(b, $ys, limit=10000), limit=10000)"},
        };
        for (const auto& test : cases) {
            const auto result = testContext.GetSession().ExecuteQuery(
                TStringBuilder() << "PRAGMA YqlSelect = 'force'; " << test.Query,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), test.Title << ": " << result.GetIssues().ToString());
            const auto plan = TString{*result.GetStats()->GetPlan()};
            const auto simplified = GetSimplifiedPlan(plan);
            const auto* read = FindOperatorByStringField(simplified, "Name", test.FullScan ? "TableFullScan" : "TableRangeScan");
            UNIT_ASSERT_C(read, test.Title << ": " << plan);
            UNIT_ASSERT_C(GetStringField(*read, "Table").StartsWith(test.Table), test.Title << ": " << plan);
            const auto& fields = read->GetMapSafe();
            if (test.FullScan || !test.Expression.empty()) {
                UNIT_ASSERT_C(!fields.contains("ReadRanges"), test.Title << ": " << plan);
                if (!test.Expression.empty()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*read, "ReadRangesExpression"), test.Expression, test.Title << ": " << plan);
                }
            } else {
                UNIT_ASSERT_C(fields.contains("ReadRanges"), test.Title << ": " << plan);
                UNIT_ASSERT_C(!fields.contains("ReadRangesExpression"), test.Title << ": " << plan);
                const auto& ranges = fields.at("ReadRanges").GetArraySafe();
                UNIT_ASSERT_VALUES_EQUAL_C(ranges.size(), test.Ranges.size(), test.Title << ": " << plan);
                for (size_t i = 0; i < ranges.size(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C(ranges[i].GetStringSafe(), test.Ranges[i], test.Title << ": " << plan);
                }
            }
        }
    }

    Y_UNIT_TEST(ExplainUnknownNamesSpanResultSetsAndViews) {
        TExplainPlanTestContext testContext;
        auto tableSession = testContext.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto schema = tableSession.ExecuteSchemeQuery(
            "CREATE TABLE `/Root/unknowns` (a Int64 NOT NULL, PRIMARY KEY (a));").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        // The computed bounds are printable. Oversized typed literals still need
        // distinct opaque names, stable across the two views of each result set.
        TStringBuilder query;
        query << "PRAGMA YqlSelect = 'force'; DECLARE $p AS Int64;\n";
        for (size_t i = 1; i <= 2; ++i) {
            query << "SELECT a, Json('\"" << TString(5000, i == 1 ? 'x' : 'y') << "\"') AS payload "
                  << "FROM `/Root/unknowns` WHERE a > $p + " << i << ";\n";
        }
        const auto result = testContext.GetSession().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const TString plan{*result.GetStats()->GetPlan()};
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plan, &json, true));
        for (const TStringBuf view : {"Plan", "SimplifiedPlan"}) {
            const auto& root = view == "Plan" ? json["Plan"]["Plans"].GetArraySafe().front() : json["SimplifiedPlan"];
            const auto& results = root["Plans"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL_C(results.size(), 2, plan);
            for (size_t i = 0; i < results.size(); ++i) {
                const auto* read = FindOperatorByStringField(results[i], "Name", "TableRangeScan");
                UNIT_ASSERT_C(read, plan);
                UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*read, "ReadRangesExpression"),
                    TStringBuilder() << "a ∈ ($p + " << i + 1 << ", +∞)", plan);
                const TString projection = TStringBuilder() << "Map [payload := f" << i + 1 << "(…)]";
                UNIT_ASSERT_C(FindOperatorByStringField(results[i], "Name", projection), plan);
                UNIT_ASSERT(!read->Has("ReadRanges"));
                UNIT_ASSERT_VALUES_EQUAL(read->GetMapSafe().at("ReadRangesKeys").GetArraySafe().size(), 1);
            }
        }
    }

    Y_UNIT_TEST_TWIN(ExplainRangeComposite, ColumnStorage) {
        TExplainPlanTestContext testContext;
        auto tableSession = testContext.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = tableSession.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/composite` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                PRIMARY KEY (a, b)
            )
        )" << (ColumnStorage ? " WITH (STORE = column);" : ";")).GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        const std::pair<TStringBuf, TStringBuf> cases[] = {
            {"a = 1 AND b >= 10 AND b < 20", "[{a: 1, b: 10}, {a: 1, b: 20})"},
            // A bound on a key prefix covers every value of the remaining key columns.
            {"a = 1", "({a: 1, b: -∞}, {a: 1, b: +∞})"},
        };
        for (const auto& [predicate, expectedRange] : cases) {
            const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder()
                << "PRAGMA YqlSelect = 'force'; SELECT a, b, c FROM `/Root/composite` WHERE " << predicate << " AND c = 7;");
            const auto simplifiedPlan = GetSimplifiedPlan(plan);
            const auto* readOp = FindOperatorByStringField(simplifiedPlan, "Name", "TableRangeScan");
            UNIT_ASSERT_C(readOp, plan);
            UNIT_ASSERT_VALUES_EQUAL_C(readOp->GetMapSafe().at("ReadRanges").GetArraySafe().size(), 1, plan);
            UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRanges", TString(expectedRange)), plan);
            for (const auto* column : {"a", "b", "c"}) {
                UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", column), plan);
            }
        }

        // IN over tuples in another order than the key: every tuple is a point of the key.
        const auto tuplePlan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT a, b, c FROM `/Root/composite` WHERE (b, a) IN ((10, 1), (20, 2)) AND c = 7;
        )");
        const auto simplifiedTuplePlan = GetSimplifiedPlan(tuplePlan);
        const auto* tupleReadOp = FindOperatorByStringField(simplifiedTuplePlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(tupleReadOp, tuplePlan);
        UNIT_ASSERT_VALUES_EQUAL_C(tupleReadOp->GetMapSafe().at("ReadRanges").GetArraySafe().size(), 2, tuplePlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*tupleReadOp, "ReadRanges", "[{a: 1, b: 10}, {a: 1, b: 10}]"), tuplePlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*tupleReadOp, "ReadRanges", "[{a: 2, b: 20}, {a: 2, b: 20}]"), tuplePlan);
    }

    Y_UNIT_TEST(ExplainUuidReadRanges) {
        TExplainPlanTestContext testContext;
        auto tableSession = testContext.GetKikimr().GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/uuid_keys` (
                k Uuid,
                v Int64,
                PRIMARY KEY (k)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        const TStringBuf uuid = "00112233-4455-6677-8899-aabbccddeeff";
        const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder()
            << "PRAGMA YqlSelect = 'force'; SELECT * FROM `/Root/uuid_keys` WHERE k = Uuid('" << uuid << "');");
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* readOp = FindOperatorByStringField(simplifiedPlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(readOp, plan);
        const TString expectedRange = TStringBuilder() << "[{k: " << uuid << "}, {k: " << uuid << "}]";
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRanges", expectedRange), plan);
    }

    Y_UNIT_TEST(ExplainAnalyzeSimplifiedPlanCpuWithActualRows) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "TableFullScan", "StageGuid": "stage-1",
                "Operators": [{"Name": "TableFullScan", "OperatorId": 1}],
                "Stats": {
                    "Table": [{"Path": "/Root/t1", "ReadRows": {"Sum": 6}, "ReadBytes": {"Sum": 64}}],
                    "CpuTimeUs": {"Max": 7000}
                }
            }],
            "SimplifiedPlan": {
                "Node Type": "TableFullScan",
                "Operators": [{"Name": "TableFullScan", "OperatorId": 1, "Table": "/Root/t1"}]
            }
        })";

        const auto simplifiedPlan = GetRboAnalyzeSimplifiedPlan(txPlan);
        const auto& fullScan = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "TableFullScan");
        UNIT_ASSERT_VALUES_EQUAL_C(fullScan.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, simplifiedPlan);
        AssertRboCpuValues(fullScan, 7, 7, simplifiedPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeRuntimeStatsMatchTypesWithinStage) {
        const TString txPlan = R"json({
            "Plans": [{
                "StageGuid": "stage-1",
                "Operators": [
                    {"Name": "Map [Join := 1]", "OperatorId": 1},
                    {"Name": "Filter", "OperatorId": 2, "RuntimeStatsType": "Filter"},
                    {"Name": "Aggregate", "OperatorId": 3, "RuntimeStatsType": "Aggregation"},
                    {"Name": "InnerJoin (BlockHash)", "OperatorId": 4, "RuntimeStatsType": "Join"},
                    {"Name": "InnerJoin (Lookup)", "OperatorId": 5}
                ],
                "Stats": {"Operator": [
                    {"Type": "Join", "Id": "0", "Rows": {"Sum": 50}, "Bytes": {"Sum": 500}},
                    {"Type": "Aggregation", "Id": "0", "Rows": {"Sum": 10}, "Bytes": {"Sum": 100}},
                    {"Type": "Filter", "Id": "0", "Rows": {"Sum": 20}, "Bytes": {"Sum": 200}}
                ]},
                "Plans": [{
                    "StageGuid": "stage-2",
                    "Operators": [{"Name": "Other filter", "OperatorId": 6, "RuntimeStatsType": "Filter"}],
                    "Stats": {"Operator": [
                        {"Type": "Filter", "Id": "0", "Rows": {"Sum": 70}, "Bytes": {"Sum": 700}}
                    ]}
                }]
            }],
            "SimplifiedPlan": {
                "Operators": [{"Name": "Map [Join := 1]", "OperatorId": 1}],
                "Plans": [
                    {"Operators": [{"Name": "Filter", "OperatorId": 2}]},
                    {"Operators": [{"Name": "Aggregate", "OperatorId": 3}]},
                    {"Operators": [{"Name": "InnerJoin (BlockHash)", "OperatorId": 4}]},
                    {"Operators": [{"Name": "InnerJoin (Lookup)", "OperatorId": 5}]},
                    {"Operators": [{"Name": "Other filter", "OperatorId": 6}]}
                ]
            }
        })json";

        NJson::TJsonValue json;
        NJson::ReadJsonTree(txPlan, &json, true);
        for (bool reverse : {false, true}) {
            if (reverse) {
                auto& stats = json["Plans"][0]["Stats"]["Operator"].GetArraySafe();
                std::reverse(stats.begin(), stats.end());
            }
            NKqpProto::TKqpStatsQuery queryStats;
            const auto plan = SerializeRBOAnalyzePlan({WriteJson(json, false)}, queryStats);
            UNIT_ASSERT_C(!plan.Contains("\"RuntimeStatsType\""), plan);
            UNIT_ASSERT_C(!plan.Contains("\"OperatorId\""), plan);
            const auto simplified = GetSimplifiedPlan(plan);
            for (const auto& [name, rows] : TVector<std::pair<TString, int>>{
                    {"Filter", 20}, {"Aggregate", 10}, {"InnerJoin (BlockHash)", 50}, {"Other filter", 70}}) {
                const auto& op = FindRequiredOperatorByStringField(simplified, "Name", name);
                UNIT_ASSERT_VALUES_EQUAL_C(op["A-Rows"].GetDoubleSafe(), rows, plan);
                UNIT_ASSERT_VALUES_EQUAL_C(op["A-Size"].GetDoubleSafe(), rows * 10, plan);
            }
            for (const auto& name : {"Map [Join := 1]", "InnerJoin (Lookup)"}) {
                const auto& op = FindRequiredOperatorByStringField(simplified, "Name", name);
                UNIT_ASSERT_C(!op.Has("A-Rows") && !op.Has("A-Size"), plan);
            }
        }
    }

    Y_UNIT_TEST(ExplainAnalyzeAmbiguousRuntimeStatsUseStageFallback) {
        const TString txPlan = R"({
            "Plans": [{
                "StageGuid": "stage-1",
                "Operators": [
                    {"Name": "Map", "OperatorId": 1},
                    {"Name": "Filter", "OperatorId": 2, "RuntimeStatsType": "Filter", "UseStageStats": true}
                ],
                "Stats": {"OutputRows": {"Sum": 7}, "OutputBytes": {"Sum": 70}, "Operator": [
                    {"Type": "Filter", "Id": "0", "Rows": {"Sum": 20}, "Bytes": {"Sum": 200}}
                ]}
            }],
            "SimplifiedPlan": {
                "Operators": [{"Name": "Map", "OperatorId": 1}],
                "Plans": [{"Operators": [{"Name": "Filter", "OperatorId": 2}]}]
            }
        })";

        for (bool duplicateOperator : {false, true}) {
            NJson::TJsonValue json;
            NJson::ReadJsonTree(txPlan, &json, true);
            auto& stage = json["Plans"][0];
            if (duplicateOperator) {
                // Count all execution candidates, including ones absent from
                // the simplified plan. Their counters may already be combined.
                auto duplicate = stage["Operators"][1];
                duplicate["OperatorId"] = 3;
                duplicate.EraseValue("UseStageStats");
                stage["Operators"].AppendValue(duplicate);
            } else {
                auto duplicate = stage["Stats"]["Operator"][0];
                duplicate["Id"] = "1";
                stage["Stats"]["Operator"].AppendValue(duplicate);
            }
            const auto simplified = GetRboAnalyzeSimplifiedPlan(WriteJson(json, false));
            const auto& filter = FindRequiredOperatorByStringField(simplified, "Name", "Filter");
            UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Rows"].GetDoubleSafe(), 7, simplified);
            UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Size"].GetDoubleSafe(), 70, simplified);
        }
    }

    Y_UNIT_TEST_TWIN(ExplainAnalyzeRuntimeStatsFallbackPerMetric, RowsOnly) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "Broadcast", "PlanNodeType": "Connection", "Stats": {"Tasks": 4},
                "Plans": [{
                    "StageGuid": "stage-1",
                    "Operators": [{"Name": "Filter", "OperatorId": 1, "RuntimeStatsType": "Filter"}],
                    "Stats": {
                        "Operator": [{"Type": "Filter", "Id": "0"}],
                        "OutputRows": {"Sum": 80}, "OutputBytes": {"Sum": 800}, "CpuTimeUs": {"Max": 7000}
                    }
                }]
            }],
            "SimplifiedPlan": {"Operators": [{"Name": "Filter", "OperatorId": 1}]}
        })";
        NJson::TJsonValue json;
        NJson::ReadJsonTree(txPlan, &json, true);
        auto& stat = json["Plans"][0]["Plans"][0]["Stats"]["Operator"][0];
        stat[RowsOnly ? "Rows" : "Bytes"]["Sum"] = RowsOnly ? 17 : 170;
        const auto simplified = GetRboAnalyzeSimplifiedPlan(WriteJson(json, false));
        const auto& filter = FindRequiredOperatorByStringField(simplified, "Name", "Filter");
        UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Rows"].GetDoubleSafe(), RowsOnly ? 17 : 20, simplified);
        UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Size"].GetDoubleSafe(), RowsOnly ? 200 : 170, simplified);
        AssertRboCpuValues(filter, 7, 7, simplified);
    }

    Y_UNIT_TEST_TWIN(ExplainAnalyzeStageStatsUseLastNonMapOperator, MultipleNonMap) {
        NTests::TIdTestContext ctx;
        const auto a = ctx.Id("a");
        const auto b = ctx.Id("b");
        TIntrusivePtr<IOperator> input = ctx.Read({a});
        if (MultipleNonMap) {
            input = MakeIntrusive<TOpFilter>(input, ctx.Pos, ctx.Constant());
        }
        auto root = ctx.Root(ctx.Copies(input, {{b, a}}), {{b, "b"}});
        root->PlanProps.InfoUnitRegistry.FinalizeDisplayNames({a, b});
        TAssignStagesStage().RunStage(*root, ctx.RboCtx);
        for (const auto& item : *root) {
            item.Current->Props.Statistics.emplace();
            item.Current->Props.Cost = 0;
        }

        ui64 nodeId = 0;
        ui32 operatorId = 0;
        THashMap<IOperator*, ui32> operatorIds;
        auto execution = root->GetExecutionJson(nodeId, operatorId, operatorIds);
        auto& stage = execution["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(stage["Operators"].GetArraySafe().size(), MultipleNonMap ? 3 : 2);
        stage["Stats"]["OutputRows"]["Sum"] = 42;
        stage["Stats"]["OutputBytes"]["Sum"] = 420;
        stage["Stats"]["CpuTimeUs"]["Max"] = 7000;
        NJson::TJsonValue txPlan;
        txPlan["Plans"].AppendValue(execution);
        txPlan["SimplifiedPlan"] = root->GetExplainJson(nodeId, operatorIds);

        NKqpProto::TKqpStatsQuery queryStats;
        const auto plan = SerializeRBOAnalyzePlan({WriteJson(txPlan, false)}, queryStats);
        UNIT_ASSERT_C(!plan.Contains("\"UseStageStats\""), plan);
        const auto simplified = GetSimplifiedPlan(plan);
        const auto& scan = FindRequiredOperatorByStringField(simplified, "Name", "TableFullScan");
        if (MultipleNonMap) {
            UNIT_ASSERT_C(!scan.Has("A-Rows") && !scan.Has("A-Size"), plan);
            const auto& filter = FindRequiredOperatorByStringField(simplified, "Name", "Filter");
            UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Rows"].GetDoubleSafe(), 42, plan);
            UNIT_ASSERT_VALUES_EQUAL_C(filter["A-Size"].GetDoubleSafe(), 420, plan);
            AssertNoRboCpuValues(filter, simplified);
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(scan["A-Rows"].GetDoubleSafe(), 42, plan);
            UNIT_ASSERT_VALUES_EQUAL_C(scan["A-Size"].GetDoubleSafe(), 420, plan);
        }
        AssertNoRboCpuValues(scan, simplified);
        const auto* map = FindOperatorByNamePrefix(simplified, "Map");
        UNIT_ASSERT(map);
        AssertRboCpuValues(*map, 7, 7, simplified);
    }

    Y_UNIT_TEST(ExplainAnalyzeDuplicateExecutionOperatorIdUsesFirstMatch) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "FirstExec", "StageGuid": "stage-first",
                "Operators": [{"Name": "FirstExec", "OperatorId": 7}],
                "Stats": {"OutputRows": {"Sum": 6}, "OutputBytes": {"Sum": 60}, "CpuTimeUs": {"Max": 7000}},
                "Plans": [{
                    "Node Type": "SecondExec", "StageGuid": "stage-second",
                    "Operators": [{"Name": "SecondExec", "OperatorId": 7}],
                    "Stats": {"OutputRows": {"Sum": 11}, "OutputBytes": {"Sum": 110}, "CpuTimeUs": {"Max": 11000}}
                }]
            }],
            "SimplifiedPlan": {
                "Node Type": "First", "Operators": [{"Name": "First", "OperatorId": 7}],
                "Plans": [{
                    "Node Type": "Second", "Operators": [{"Name": "Second", "OperatorId": 7}]
                }]
            }
        })";

        const auto simplifiedPlan = GetRboAnalyzeSimplifiedPlan(txPlan);
        const auto& first = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "First");
        const auto& second = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "Second");

        UNIT_ASSERT_VALUES_EQUAL_C(first.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, simplifiedPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetMapSafe().at("A-Size").GetDoubleSafe(), 60, simplifiedPlan);
        AssertRboCpuValues(first, 7, 7, simplifiedPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(second["A-Rows"].GetDoubleSafe(), 6, simplifiedPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(second["A-Size"].GetDoubleSafe(), 60, simplifiedPlan);
        AssertNoRboCpuValues(second, simplifiedPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeMissingExecutionOperatorIdFails) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "Exec", "StageGuid": "stage-1",
                "Operators": [{"Name": "Exec", "OperatorId": 1}]
            }],
            "SimplifiedPlan": {
                "Node Type": "Missing", "Operators": [{"Name": "Missing", "OperatorId": 2}]
            }
        })";

        NKqpProto::TKqpStatsQuery queryStats;
        const TVector<const TString> txPlans = {txPlan};
        UNIT_ASSERT_EXCEPTION(SerializeRBOAnalyzePlan(txPlans, queryStats), yexception);
    }

    Y_UNIT_TEST(ExplainAnalyzeBroadcastStatsUseParentTaskCount) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "Broadcast", "PlanNodeType": "Connection",
                "Stats": {"Tasks": 4},
                "Plans": [{
                    "Node Type": "Scan", "StageGuid": "stage-1",
                    "Operators": [{"Name": "Scan", "OperatorId": 1}],
                    "Stats": {"OutputRows": {"Sum": 8}, "OutputBytes": {"Sum": 80}, "CpuTimeUs": {"Max": 7000}}
                }]
            }],
            "SimplifiedPlan": {
                "Node Type": "Scan", "Operators": [{"Name": "Scan", "OperatorId": 1}]
            }
        })";

        const auto simplifiedPlan = GetRboAnalyzeSimplifiedPlan(txPlan);
        const auto& scan = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "Scan");

        UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-Rows").GetDoubleSafe(), 2, simplifiedPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-Size").GetDoubleSafe(), 20, simplifiedPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-SelfCpu").GetDoubleSafe(), 7, simplifiedPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeMultiOperatorCpuUsesTopOperator) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "Stage", "StageGuid": "stage-1",
                "Operators": [
                    {"Name": "Top", "OperatorId": 1},
                    {"Name": "Inner", "OperatorId": 2}
                ],
                "Stats": {"CpuTimeUs": {"Max": 7000}}
            }],
            "SimplifiedPlan": {
                "Node Type": "Top", "Operators": [{"Name": "Top", "OperatorId": 1}],
                "Plans": [{
                    "Node Type": "Inner", "Operators": [{"Name": "Inner", "OperatorId": 2}]
                }]
            }
        })";

        const auto simplifiedPlan = GetRboAnalyzeSimplifiedPlan(txPlan);
        const auto& top = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "Top");
        const auto& inner = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "Inner");

        AssertRboCpuValues(top, 7, 7, simplifiedPlan);
        AssertNoRboCpuValues(inner, simplifiedPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeCpuAbsentDoesNotAddCpuFields) {
        const TString txPlan = R"({
            "Plans": [{
                "Node Type": "Scan", "StageGuid": "stage-1",
                "Operators": [{"Name": "Scan", "OperatorId": 1}],
                "Stats": {"OutputRows": {"Sum": 6}}
            }],
            "SimplifiedPlan": {
                "Node Type": "Scan", "Operators": [{"Name": "Scan", "OperatorId": 1}]
            }
        })";

        const auto simplifiedPlan = GetRboAnalyzeSimplifiedPlan(txPlan);
        const auto& scan = FindRequiredOperatorByStringField(simplifiedPlan, "Name", "Scan");

        UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, simplifiedPlan);
        AssertNoRboCpuValues(scan, simplifiedPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeRangePushdown) {
        TExplainPlanTestContext testContext;
        BulkUpsertExplainPlanTestRows(testContext.GetKikimr());
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplainAnalyze(session, R"(
            PRAGMA YqlSelect = 'force';
            SELECT count(*) FROM `/Root/t1` AS t1 WHERE t1.a > 5;
        )");
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* readOp = FindOperatorByStringField(simplifiedPlan, "Name", "TableRangeScan");
        UNIT_ASSERT_C(readOp, plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRangesKeys", "a"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadRanges", "({a: 5}, {a: +∞})"), plan);
        const auto& columns = readOp->GetMapSafe().at("Columns").GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL_C(columns.size(), 1, plan);
        // The range-only key is not live after pushdown, so its display name retains an IU suffix.
        UNIT_ASSERT_C(columns.front().GetStringSafe().StartsWith("t1.a_"), plan);
        UNIT_ASSERT_C(readOp->GetMapSafe().contains("A-Rows"), plan);
        UNIT_ASSERT_C(readOp->GetMapSafe().at("A-Rows").GetDoubleSafe() > 0, plan);
        UNIT_ASSERT_C(readOp->GetMapSafe().contains("A-Size"), plan);
        UNIT_ASSERT_C(readOp->GetMapSafe().at("A-Size").GetDoubleSafe() > 0, plan);
    }

    Y_UNIT_TEST(ExplainAggregate) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto aggregatePlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.b, sum(t1.a) as total_price, count(t1.a) as cnt
            from `/Root/t1` as t1
            group by t1.b;
        )");
        const auto simplifiedAggregatePlan = GetSimplifiedPlan(aggregatePlan);
        const auto* count = FindAggregation(simplifiedAggregatePlan, "count");
        UNIT_ASSERT_C(count, aggregatePlan);
        UNIT_ASSERT_C(FindAggregation(simplifiedAggregatePlan, "sum"), aggregatePlan);
        UNIT_ASSERT_C(!GetBoolField(*count, "Distinct"), aggregatePlan);
        UNIT_ASSERT_C(!GetStringField(*count, "Output").empty(), aggregatePlan);
        UNIT_ASSERT_VALUES_EQUAL_C((*count)["Arguments"].GetArraySafe().size(), 1, aggregatePlan);
    }

    Y_UNIT_TEST(ExplainUnionAll) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto unionPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.a from `/Root/t1` as t1
            union all
            select t2.a from `/Root/t2` as t2;
        )");
        const auto simplifiedUnionPlan = GetSimplifiedPlan(unionPlan);
        const auto* unionOp = FindOperatorByStringField(simplifiedUnionPlan, "Name", "UnionAll");
        UNIT_ASSERT_C(unionOp, unionPlan);
        UNIT_ASSERT_C(!GetBoolField(*unionOp, "Ordered"), unionPlan);
        UNIT_ASSERT_C(StringArrayFieldContains(*unionOp, "Columns", "a"), unionPlan);
        UNIT_ASSERT_VALUES_EQUAL_C(unionOp->GetMapSafe().at("Columns").GetArraySafe().size(), 1, unionPlan);
    }

    Y_UNIT_TEST(ExplainParameterSourceColumns) {
        TExplainPlanTestContext testContext;
        auto plan = ExecuteExplain(testContext.GetSession(), R"(
            DECLARE $param AS List<Struct<id:Int32,value:String>>;
            SELECT id, value FROM AS_TABLE($param);
        )");
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* source = FindOperatorByStringField(simplifiedPlan, "Name", "EmptySource");
        UNIT_ASSERT_C(source, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*source, "Parameter"), "$param", plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*source, "Columns", "id"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*source, "Columns", "value"), plan);
        UNIT_ASSERT_VALUES_EQUAL_C(source->GetMapSafe().at("Columns").GetArraySafe().size(), 2, plan);
    }

    Y_UNIT_TEST(ExplainScalarSubquery) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto scalarSubplanPlan = ExecuteExplain(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.a
            from `/Root/t1` as t1
            where t1.a = (select max(t2.a) from `/Root/t2` as t2);
        )");
        const auto simplifiedScalarSubplanPlan = GetSimplifiedPlan(scalarSubplanPlan);
        // A global max already produces exactly one row, so scalar inlining
        // does not need a count/min aggregate to validate the row count.
        UNIT_ASSERT_C(FindAggregation(simplifiedScalarSubplanPlan, "max"), scalarSubplanPlan);
        UNIT_ASSERT_C(!FindAggregation(simplifiedScalarSubplanPlan, "count"), scalarSubplanPlan);
        UNIT_ASSERT_C(!FindAggregation(simplifiedScalarSubplanPlan, "min"), scalarSubplanPlan);
        UNIT_ASSERT_C(FindOperatorByStringFieldContaining(simplifiedScalarSubplanPlan, "Name", "Join"), scalarSubplanPlan);
    }

    Y_UNIT_TEST(ExplainAnalyzeScalarSubquery) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplainAnalyze(session, R"(
            PRAGMA YqlSelect = 'force';
            select t1.a
            from `/Root/t1` as t1
            where t1.a = (select max(t2.a) from `/Root/t2` as t2);
        )");

        NJson::TJsonValue planJson;
        UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
        const auto& planMap = planJson.GetMapSafe();
        const auto& simplifiedPlan = planMap.at("SimplifiedPlan");

        const auto* unionAll = FindConnectionNode(simplifiedPlan, "UnionAll");
        UNIT_ASSERT_C(unionAll, plan);
        UNIT_ASSERT_C(!unionAll->GetMapSafe().contains("OperatorId"), plan);
        UNIT_ASSERT_C(!unionAll->GetMapSafe().contains("Operators"), plan);

        THashSet<i64> executionOperatorIds;
        THashSet<i64> simplifiedOperatorIds;
        CollectOperatorIds(planMap.at("Plan"), executionOperatorIds);
        CollectOperatorIds(simplifiedPlan, simplifiedOperatorIds);
        UNIT_ASSERT_C(executionOperatorIds.empty(), plan);
        UNIT_ASSERT_C(simplifiedOperatorIds.empty(), plan);
    }

    Y_UNIT_TEST(ExplainHidesOperatorIds) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        const auto plan = ExecuteExplain(session, "SELECT a FROM `/Root/t1`;");

        NJson::TJsonValue planJson;
        UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
        const auto& planMap = planJson.GetMapSafe();
        const auto& simplifiedPlan = planMap.at("SimplifiedPlan");
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "Name", "TableFullScan"), plan);

        THashSet<i64> operatorIds;
        CollectOperatorIds(planMap.at("Plan"), operatorIds);
        CollectOperatorIds(simplifiedPlan, operatorIds);
        UNIT_ASSERT_C(operatorIds.empty(), plan);
    }

    Y_UNIT_TEST(ExplainStageConnections) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto connectionPlan = ExecuteExplainAnalyze(session, R"(
            PRAGMA YqlSelect = 'force';
            select count(*)
            from `/Root/t1` as t1
            inner join `/Root/t2` as t2 on t1.a = t2.b;
        )");

        const auto simplifiedConnectionPlan = GetSimplifiedPlan(connectionPlan);
        const auto* unionAll = FindConnectionNode(simplifiedConnectionPlan, "UnionAll");
        const auto* broadcast = FindConnectionNode(simplifiedConnectionPlan, "Broadcast");
        UNIT_ASSERT_C(unionAll, connectionPlan);
        UNIT_ASSERT_C(broadcast, connectionPlan);
        UNIT_ASSERT_C(!unionAll->GetMapSafe().contains("OperatorId"), connectionPlan);
        UNIT_ASSERT_C(!unionAll->GetMapSafe().contains("Operators"), connectionPlan);
        UNIT_ASSERT_C(!broadcast->GetMapSafe().contains("OperatorId"), connectionPlan);
        UNIT_ASSERT_C(!broadcast->GetMapSafe().contains("Operators"), connectionPlan);
        UNIT_ASSERT_C(!FindConnectionNode(simplifiedConnectionPlan, "Map"), connectionPlan);
    }

    Y_UNIT_TEST(ExplainMultipleSelect) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplain(session, R"(
            SELECT 1 as x; SELECT 2 as y;
        )");
    }

    Y_UNIT_TEST(ExplainAnalyzeMultipleSelect) {
        TExplainPlanTestContext testContext;
        auto& session = testContext.GetSession();
        auto plan = ExecuteExplainAnalyze(session, R"(
            SELECT * from `/Root/t1`; SELECT * from `/Root/t1`;
        )");
        plan = ExecuteExplainAnalyze(session, R"(
            SELECT 1; SELECT 1;
        )");
    }

    Y_UNIT_TEST_TWIN(ExplainAnalyzeMultipleResultContainers, ConcurrentResults) {
        TKikimrRunner kikimr(NKqp::TKikimrSettings(CreateExplainPlanTestAppConfig()).SetWithSampleTables(false));
        auto session = CreateQuerySession(kikimr);
        // ExecuteQuery enables concurrent results internally. Use streaming to
        // exercise separate query blocks as well as a shared result container.
        auto stream = session.StreamExecuteQuery("SELECT 1 AS x; SELECT 2 AS y, 3 AS z;",
            NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()
                .ConcurrentResultSets(ConcurrentResults).StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());

        TMap<ui64, TString> results;
        bool hasPlan = false;
        for (;;) {
            auto part = stream.ReadNext().ExtractValueSync();
            if (!part.IsSuccess()) {
                UNIT_ASSERT_C(part.EOS(), part.GetIssues().ToString());
                break;
            }
            if (part.HasResultSet()) {
                results[part.GetResultSetIndex()] += FormatResultSetYson(part.ExtractResultSet());
            }
            if (part.GetStats() && part.GetStats()->GetPlan()) {
                hasPlan = true;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(results.at(0), "[[1]]");
        UNIT_ASSERT_VALUES_EQUAL(results.at(1), "[[2;3]]");
        UNIT_ASSERT(hasPlan);
    }

    Y_UNIT_TEST(Explain) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));

        {
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();
            TString t = R"(
                CREATE TABLE `/Root/t1` (
                    a Int64	NOT NULL,
                    b Int64,
                    c Int64,
                    primary key(a)
                ) WITH (STORE = column);

                CREATE TABLE `/Root/t2` (
                    a Int64	NOT NULL,
                    b Int64,
                    c Int64,
                    primary key(a)
                ) WITH (STORE = column);
            )";

            Y_ENSURE(session.ExecuteSchemeQuery(t).GetValueSync().IsSuccess());
        }

        {
            auto db = kikimr.GetQueryClient();
            auto res = db.GetSession().GetValueSync();
            NStatusHelpers::ThrowOnError(res);
            auto session = res.GetSession();

            auto result =
                session.ExecuteQuery(
                    R"(
                        PRAGMA YqlSelect = 'force';
                        select count(*)
                        from `/Root/t1` as t1
                        inner join `/Root/t2` as t2 on t1.a = t2.b;
                    )",
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();

            result.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            auto plan = TString{*result.GetStats()->GetPlan()};
            Cout << plan << Endl;
            NYdb::NConsoleClient::TQueryPlanPrinter queryPlanPrinter(NYdb::NConsoleClient::EDataFormat::PrettyTable, true, Cout, 0);
            queryPlanPrinter.Print(plan);
        }
    }

    Y_UNIT_TEST(ExplainExpressionPrintingSimpleQuery) {
        TExpressionPrintingTestContext testContext;
        auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT id + 1 AS next_id
            FROM `/Root/foo`
            WHERE b > 10
            LIMIT 3;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* mapOp = FindOperatorByNamePrefix(simplifiedPlan, "Map [");
        const auto* filterOp = FindOperatorByNamePrefix(simplifiedPlan, "Filter");
        const auto* limitOp = FindOperatorByNamePrefix(simplifiedPlan, "Limit");
        UNIT_ASSERT_C(mapOp, plan);
        UNIT_ASSERT_C(filterOp, plan);
        UNIT_ASSERT_C(limitOp, plan);

        const auto mapName = GetStringField(*mapOp, "Name");
        UNIT_ASSERT_C(mapName == "Map [next_id := `/Root/foo`.id + 1]", plan);
        const auto predicate = GetStringField(*filterOp, "Predicate");
        UNIT_ASSERT_C(predicate == "`/Root/foo`.b > 10", plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*limitOp, "Limit"), "3", plan);

        // A unique public name needs no final output-renaming OrderedMap,
        // independently of which physical-stage lowering path is selected.
        for (const bool peephole : {false, true}) {
            const TString query = TStringBuilder()
                << "PRAGMA YqlSelect = 'force';\n"
                << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = '" << (peephole ? "true" : "false") << "';\n"
                << "SELECT 1 FROM `/Root/foo` LIMIT 1;";
            const auto result = testContext.GetSession().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const TString smallPlan{*result.GetStats()->GetPlan()};
            UNIT_ASSERT_C(FindOperatorByStringField(GetSimplifiedPlan(smallPlan), "Name", "Map [column0 := 1]"), smallPlan);
            const TString ast{*result.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("column0") && !ast.Contains("column0_"), ast);
            UNIT_ASSERT_C(!ast.Contains("OrderedMap"), ast);

            const auto executed = testContext.GetSession().ExecuteQuery(query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(executed.IsSuccess(), executed.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(executed.GetResultSet(0).GetColumnsMeta().at(0).Name, "column0");
        }
    }

    Y_UNIT_TEST(ExplainExpressionPrintingJoinPredicate) {
        TExpressionPrintingTestContext testContext;
        auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT count(*)
            FROM `/Root/foo` AS t1
            INNER JOIN `/Root/bar` AS t2
                ON t1.id = t2.id AND t1.b < t2.c;
        )");

        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* joinOp = FindOperatorByStringField(simplifiedPlan, "JoinKind", "Inner");
        UNIT_ASSERT_C(joinOp, plan);
        const auto condition = GetStringField(*joinOp, "Condition");
        UNIT_ASSERT_VALUES_EQUAL_C(condition, "t1.id = t2.id", plan);
        UNIT_ASSERT_VALUES_EQUAL_C((*joinOp)["Filters"].GetArraySafe().size(), 1, plan);
        UNIT_ASSERT_VALUES_EQUAL_C((*joinOp)["Filters"].GetArraySafe()[0].GetStringSafe(), "t1.b < t2.c", plan);
    }

    Y_UNIT_TEST(ExplainCorrelatedInConditions) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT `left side`.b IN (
                SELECT `right side`.c FROM `/Root/bar` AS `right side`
                WHERE `right side`.id = `left side`.id
            ) AS matched FROM `/Root/foo` AS `left side`;
        )");
        const auto simplified = GetSimplifiedPlan(plan);
        const auto* join = FindOperatorByStringField(simplified, "JoinKind", "LeftMark");
        UNIT_ASSERT_C(join, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*join, "Condition"), "`left side`.id = `right side`.id", plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*join, "MarkCondition"), "`left side`.b = `right side`.c", plan);
    }

    Y_UNIT_TEST(ExplainParameterizedReadLimit) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            DECLARE $n AS Uint64;
            SELECT id FROM `/Root/foo` LIMIT $n;
        )");
        const auto simplified = GetSimplifiedPlan(plan);
        const auto* read = FindOperatorByStringField(simplified, "Table", "foo");
        UNIT_ASSERT_C(read, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*read, "Limit"), "$n", plan);

        const auto page = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            DECLARE $n AS Uint64;
            SELECT t.b FROM `/Root/baz` AS t WHERE t.id >= 5 LIMIT 8 OFFSET $n;
        )");
        const auto pagePlan = GetSimplifiedPlan(page);
        const auto& range = FindRequiredOperatorByStringField(pagePlan, "Table", "baz");
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(range, "Limit"), "SaturatingAdd(8, $n)", page);
    }

    Y_UNIT_TEST(ExplainParameterSpellingAcrossOperators) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            DECLARE $`lower bound` AS Int64;
            SELECT t.id FROM `/Root/baz` AS t WHERE t.id >= $`lower bound` AND t.b != $`lower bound`;
        )");
        const auto simplified = GetSimplifiedPlan(plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplified, "Predicate", "t.b != $`lower bound`"), plan);
        const auto* read = FindOperatorByStringField(simplified, "Table", "baz");
        UNIT_ASSERT_C(read, plan);
        UNIT_ASSERT_VALUES_EQUAL_C((*read)["ReadRanges"].GetArraySafe().at(0).GetStringSafe(),
            "[{id: $`lower bound`}, {id: +∞})", plan);

        const auto page = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            DECLARE $`skip rows` AS Uint64;
            SELECT id FROM `/Root/baz` AS t ORDER BY t.b LIMIT 10 OFFSET $`skip rows`;
        )");
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(page, &json, true));
        for (const TStringBuf view : {"Plan", "SimplifiedPlan"}) {
            const auto& limit = FindRequiredOperatorByStringField(json[view], "Offset", "$`skip rows`");
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(limit, "Limit"), "10", view);
            const auto& sort = FindRequiredOperatorByStringField(json[view], "Name", "TopSort");
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(sort, "Limit"), "SaturatingAdd(10, $`skip rows`)", view);
            UNIT_ASSERT_C(FindOperatorByStringField(json[view], "Name", "Map [pass-through]"), page);
        }
    }

    Y_UNIT_TEST(ExplainLoweredMembership) {
        TExplainPlanTestContext testContext;
        // Pushing just the first conjunct into a column table leaves a
        // dictionary lookup in the residual filter. Exercise both key widths.
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            {"t.b IN (1l, 2l, 3l, 4l, 5l, 6l)", "t.b IN (1, 2, 3, 4, 5, 6)"},
            {"t.b NOT IN (1, 2, 3, 4, 5, 6)", "t.b NOT IN (1, 2, 3, 4, 5, 6)"},
            {"t.b IN (1.0, 2.0, 3.0, 4.0, 5.0, 6.0)", "t.b IN (1.0, 2.0, 3.0, 4.0, 5.0, 6.0)"},
            {"(t.a + 1) IN (1l, 2l, 3l, 4l, 5l, 6l)", "t.a + 1 IN (1, 2, 3, 4, 5, 6)"},
            {"Coalesce(t.b, 0) IN (1l, 2l, 3l, 4l, 5l, 6l)", "Coalesce(t.b, 0) IN (1, 2, 3, 4, 5, 6)"},
            {"(t.b IN (1l, 2l, 3l, 4l, 5l, 6l)) IS NULL", "(t.b IN (1, 2, 3, 4, 5, 6)) IS NULL"},
            {"t.b NOT IN $keys", "t.b NOT IN $keys"},
            {"t.b IN (1, 2, 3, 4, 5, 6) OR t.b = 8", "t.b IN (1, 2, 3, 4, 5, 6) OR t.b = 8"},
            {"t.b IN (1l, 2l, 3l, 4l, 5l, 6l, 7l, 8l, 9l, 10l, 11l, 12l, 13l, 14l, 15l, 16l, 17l, 18l)",
                "t.b IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, ... (2 more))"},
        };
        for (const auto& [where, expected] : cases) {
            const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder()
                << "PRAGMA YqlSelect = 'force'; "
                << (where.Contains("$keys") ? "DECLARE $keys AS List<Int64>; " : "")
                << "SELECT t.a FROM `/Root/t1` AS t WHERE t.c > 0 AND (" << where << ");");
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(plan, &json, true));
            for (const TStringBuf view : {"Plan", "SimplifiedPlan"}) {
                const auto& filter = FindRequiredOperatorByStringField(json[view], "Name", "Filter");
                UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(filter, "Predicate"), expected, plan);
            }
        }
    }

    // How SQL predicates look in explain after translation to YQL. Filters on non-key
    // columns stay in a Filter instead of becoming read ranges.
    Y_UNIT_TEST(ExplainExpressionPrintingPredicates) {
        const std::pair<TString, TString> cases[] = {
            {"t.b > 10 AND (t.c < 5 OR t.s = 'x')", R"(t.b > 10 AND (t.c < 5 OR t.s = "x"))"},
            {"t.b % 2 = 0 OR t.c IS NULL", "t.b % 2 = 0 OR t.c IS NULL"},
            {"NOT (t.b > 1 OR t.c > 1)", "NOT (t.b > 1 OR t.c > 1)"},
            {"t.b + t.c * 2 > 10", "t.b + t.c * 2 > 10"},
            {"(t.b + t.c) * 2 > 10", "(t.b + t.c) * 2 > 10"},
            {"t.b - (t.c - 1) > 0", "t.b - (t.c - 1) > 0"},
            {"-t.b > 1", "-t.b > 1"},
            {"t.b IN (1, 2, 3)", "t.b IN (1, 2, 3)"},
            {"t.b = 3 OR t.b = 1 OR t.b = 9", "t.b IN (3, 1, 9)"},
            {"t.b = 1 OR t.c = 2 OR t.b = 3", "t.b = 1 OR t.c = 2 OR t.b = 3"},
            {"t.b = 1 OR t.b = 2.5 OR t.b = 3", "t.b = 1 OR t.b = 2.5 OR t.b = 3"},
            {"NULLIF(t.b, t.c) > 0", "NULLIF(t.b, t.c) > 0"},
            {"IF(t.b = t.c, NULL, t.c) > 0", "If(t.b = t.c, NULL, t.c) > 0"},
            {"t.b NOT IN (1, 2)", "t.b NOT IN (1, 2)"},
            {"t.s IS NULL", "t.s IS NULL"},
            {"t.s = 'Зима ☃'u", R"(t.s = "Зима ☃")"},
            {"t.s == 'a == b'u", R"(t.s = "a == b")"},
            {"(t.b, t.c) IN ((1, 2), (3, 4))", "(t.b, t.c) IN ((1, 2), (3, 4))"},
            {"(CAST(t.b AS Uint64) & 7ul) = 2ul", "(CAST(t.b AS Uint64?) & 7) = 2"},
            {"Re2::Match('a.*')(t.s)", R"(Re2::Match("a.*")(ToString(t.s)))"},
            {"Re2::Match('ab+', Re2::Options(false AS CaseSensitive))(t.s)",
                R"(Re2::Match("ab+", Re2::Options(false AS CaseSensitive))(ToString(t.s)))"},
            {"t.s IS NOT NULL", "t.s IS NOT NULL"},
            {"t.b BETWEEN 1 AND 5", "t.b BETWEEN 1 AND 5"},
            {"t.b = 1 OR t.b = 2", "t.b IN (1, 2)"},
            {"t.b >= 1 AND t.b < 5", "t.b >= 1 AND t.b < 5"},
            {"t.b >= 1 AND t.c <= 5", "t.b >= 1 AND t.c <= 5"},
            {"Math::Abs(t.b) > 10", "Math::Abs(Convert(t.b, Double)) > 10"},
            {"COALESCE(t.b, 0) < 5", "Coalesce(t.b, 0) < 5"},
            {"CASE WHEN t.b > 0 THEN t.c ELSE 0 END > 1", "If(t.b > 0, t.c, 0) > 1"},
            {"t.d > Date('2020-01-01')", R"(t.d > Date("2020-01-01"))"},
            {"t.s || 'x' = 'yx'", R"(t.s || "x" = "yx")"},
            {"t.s LIKE 'ab%'", R"(StartsWith(t.s, "ab"))"},
            {"t.s LIKE '%ab'", R"(EndsWith(t.s, "ab"))"},
            {"t.s LIKE '%ab%'", R"(StringContains(t.s, "ab"))"},
            {"t.s LIKE 'ab%c_'", R"(StartsWith(t.s, "ab") AND t.s LIKE "ab%c_")"},
            {"t.s ILIKE 'ab%c_'", R"(t.s ILIKE "ab%c_")"},
            {"String::Contains(t.s, 'ab')", R"(String::Contains(ToString(t.s), "ab"))"},
            {"CAST(t.b AS String) = '1'", R"(CAST(t.b AS String?) = "1")"},
            {"t.b IS DISTINCT FROM t.c", "t.b IS DISTINCT FROM t.c"},
        };

        TExpressionPrintingTestContext testContext;
        TStringBuilder mismatches;
        for (const auto& [where, expected] : cases) {
            const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder()
                << "PRAGMA YqlSelect = 'force';\n"
                << "SELECT t.id FROM `/Root/baz` AS t WHERE " << where << ";");
            const auto simplifiedPlan = GetSimplifiedPlan(plan);
            const auto* filterOp = FindOperatorByNamePrefix(simplifiedPlan, "Filter");
            const auto predicate = filterOp ? GetStringField(*filterOp, "Predicate") : TString("<no Filter>");
            if (predicate != expected) {
                mismatches << "\n" << where << "\n  expected: " << expected << "\n  actual:   " << predicate;
            }
        }
        // Explaining is slow, so report all mismatches at once.
        UNIT_ASSERT_C(mismatches.empty(), mismatches);
    }

    Y_UNIT_TEST(ExplainWideProjection) {
        TExpressionPrintingTestContext testContext;
        TStringBuilder query;
        query << "PRAGMA YqlSelect = 'force'; SELECT ";
        for (int i = 1; i <= 40; ++i) {
            query << (i == 1 ? "" : ", ") << "t.b + " << i << " AS x" << i;
        }
        const auto plan = ExecuteExplain(testContext.GetSession(), query << " FROM `/Root/baz` AS t;");
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plan, &json, true));
        for (const TStringBuf view : {"Plan", "SimplifiedPlan"}) {
            const auto* map = FindOperatorByNamePrefix(json[view], "Map [");
            UNIT_ASSERT_C(map, view);
            const auto name = GetStringField(*map, "Name");
            UNIT_ASSERT_C(name.StartsWith("Map [x1 := t.b + 1, ") && name.EndsWith("... (32 more)]"), name);
            UNIT_ASSERT_C(name.size() <= 512, name);
        }

        // A single large value must not hide a small assignment after it.
        TStringBuilder wide;
        wide << "PRAGMA YqlSelect = 'force'; SELECT AsList(";
        for (int i = 0; i < 16; ++i) {
            wide << (i ? ", " : "") << "t.s || '" << i << "-" << TString(40, 'x') << "'";
        }
        const auto widePlan = ExecuteExplain(testContext.GetSession(), wide
            << ") AS long_value, t.id + 1 AS next_id FROM `/Root/baz` AS t;");
        UNIT_ASSERT_C(FindOperatorByStringField(GetSimplifiedPlan(widePlan), "Name",
            "Map [long_value := …, next_id := t.id + 1]"), widePlan);
    }

    Y_UNIT_TEST(ExplainExpressionElisionAcrossViews) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), TStringBuilder()
            << "PRAGMA YqlSelect = 'force'; SELECT t.id FROM `/Root/baz` AS t WHERE t.s == '"
            << TString(70 * 1024, 'x') << "';");
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plan, &json, true));
        for (const TStringBuf view : {"Plan", "SimplifiedPlan"}) {
            const auto* filter = FindOperatorByNamePrefix(json[view], "Filter");
            UNIT_ASSERT_C(filter, view);
            const TString expected = TStringBuilder() << "t.s = \"" << TString(32, 'x') << "\"…\"" << TString(16, 'x') << "\" (71680 bytes)";
            UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*filter, "Predicate"), expected, view);
        }
    }

    Y_UNIT_TEST(ExplainQuotedBindings) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT `a.x`.b + `b.y`.c AS `new total`
            FROM `/Root/foo` AS `a.x` INNER JOIN `/Root/bar` AS `b.y` ON `a.x`.id = `b.y`.id;
        )");
        const auto simplified = GetSimplifiedPlan(plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplified, "Condition", "`a.x`.id = `b.y`.id"), plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplified, "Name", "Map [`new total` := `a.x`.b + `b.y`.c]"), plan);
    }

    Y_UNIT_TEST(ExplainReservedAlias) {
        TExpressionPrintingTestContext testContext;
        const auto plan = ExecuteExplain(testContext.GetSession(), R"(
            PRAGMA YqlSelect = 'force';
            SELECT `not`.id FROM `/Root/baz` AS `not` WHERE `not`.b > 1;
        )");
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        const auto* filterOp = FindOperatorByNamePrefix(simplifiedPlan, "Filter");
        UNIT_ASSERT_C(filterOp, plan);
        UNIT_ASSERT_VALUES_EQUAL(GetStringField(*filterOp, "Predicate"), "`not`.b > 1");
    }

    Y_UNIT_TEST(ExplainExpressionPrintingJoinFilters) {
        NTests::TIdTestContext f;
        const auto leftKey = f.Id("t1.id"), rightKey = f.Id("t2.id");
        const auto leftValue = f.Id("t1.b"), rightValue = f.Id("t2.c");
        TOpJoin join(f.Read({leftKey, leftValue}), f.Read({rightKey, rightValue}), f.Pos, "Inner",
            {{leftKey, rightKey}}, {MakeBinaryPredicate("<", f.Column(leftValue), f.Column(rightValue))});
        join.Props.JoinAlgo = EJoinAlgoType::GraceJoin;
        join.Props.UseBlockHashJoin = false;
        // Explain is built after display names are frozen, where unique names stay plain.
        f.Props.InfoUnitRegistry.FinalizeDisplayNames({leftKey, rightKey, leftValue, rightValue});
        auto json = join.ToJson(0, f.Props.InfoUnitRegistry);
        UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(json, "Condition"), "t1.id = t2.id", json.GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL_C(json["Filters"].GetArraySafe().size(), 1, json.GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL_C(json["Filters"].GetArraySafe()[0].GetStringSafe(), "t1.b < t2.c", json.GetStringRobust());
    }

    Y_UNIT_TEST(ExplainAnalyzeMultipleSelectTPCDS23) {
        auto appConfig = CreateExplainPlanTestAppConfig();
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateTablesFromPath(tableSession, BenchmarkSchemaPathPrefix[EBenchType::TPCDS],
            BenchmarkSchemaPath[EBenchType::TPCDS], true);
        auto session = CreateQuerySession(kikimr);
        const TString query = R"(
            $round = ($x, $y) -> { return $x; };
            $to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
            $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
        )" + ReadBenchmarkQuery(EBenchType::TPCDS, 23);
        auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).ColumnsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[#]]");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).ColumnsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).RowsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).GetColumnsMeta()[0].Name, "c_last_name");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).GetColumnsMeta()[1].Name, "c_first_name");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).GetColumnsMeta()[2].Name, "sales");
        UNIT_ASSERT(result.GetStats());
        UNIT_ASSERT(result.GetStats()->GetPlan());
        PrintPlan(TString(*result.GetStats()->GetPlan()), /*analyzeMode=*/true);

        auto stream = session.StreamExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ConcurrentResultSets(false)
                .StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
        const auto sequential = CollectStreamResult(stream);
        CompareYson("[[#]]", sequential.ResultSetYson);
        UNIT_ASSERT(sequential.PlanJson);
    }

}

Y_UNIT_TEST_SUITE(KqpRboExplainProperties) {
    void AssertJson(const NJson::TJsonValue& actual, TStringBuf expectedText) {
        NJson::TJsonValue expected;
        UNIT_ASSERT(NJson::ReadJsonTree(expectedText, &expected));
        UNIT_ASSERT_VALUES_EQUAL(actual, expected);
    }

    Y_UNIT_TEST(NumericEstimates) {
        NTests::TIdTestContext ctx;
        const auto a = ctx.Id("a");
        auto read = ctx.Read({a});
        auto root = ctx.Root(read, {{a, "a"}});
        root->PlanProps.InfoUnitRegistry.FinalizeDisplayNames({a});
        read->Props.Statistics.emplace();
        read->Props.Statistics->ERows = 1.25;
        read->Props.Statistics->EBytes = 2048.5;
        read->Props.Cost = 3.75;
        ui64 counter = 0;
        auto plan = root->GetExplainJson(counter, {});
        const auto* scan = FindOperatorByStringField(plan, "Name", "TableFullScan");
        UNIT_ASSERT(scan);
        UNIT_ASSERT_VALUES_EQUAL((*scan)["E-Rows"].GetDoubleSafe(), 1.25);
        UNIT_ASSERT_VALUES_EQUAL((*scan)["E-Size"].GetDoubleSafe(), 2048.5);
        UNIT_ASSERT_VALUES_EQUAL((*scan)["E-Cost"].GetDoubleSafe(), 3.75);

        read->Props.Statistics->ERows = std::numeric_limits<double>::infinity();
        read->Props.Statistics->EBytes = std::numeric_limits<double>::quiet_NaN();
        read->Props.Cost = -std::numeric_limits<double>::infinity();
        plan = root->GetExplainJson(counter, {});
        scan = FindOperatorByStringField(plan, "Name", "TableFullScan");
        UNIT_ASSERT(scan);
        for (const auto* field : {"E-Rows", "E-Size", "E-Cost"}) {
            UNIT_ASSERT(!scan->Has(field));
        }
        NJson::TJsonValue parsed;
        UNIT_ASSERT(NJson::ReadJsonTree(plan.GetStringRobust(), &parsed));
    }

    Y_UNIT_TEST(SortAndWindowKeys) {
        NTests::TIdTestContext ctx;
        const auto a = ctx.Id("a, b");
        const auto b = ctx.Id("b");
        auto& registry = ctx.Props.InfoUnitRegistry;
        registry.FinalizeDisplayNames({a, b});
        auto read = ctx.Read({a, b});
        TSortIUs keys{{b, {false, false}}, {a, {true, true}}};
        const TString expected = R"([
            {"Column":"b","Ascending":false,"NullsFirst":false},
            {"Column":"a, b","Ascending":true,"NullsFirst":true}
        ])";
        TOpSort sort(read, ctx.Pos, keys);
        AssertJson(sort.ToJson(0, registry)["SortBy"], expected);
        TOpSort top(read, ctx.Pos, keys, ctx.Constant());
        AssertJson(top.ToJson(0, registry)["TopSortBy"], expected);
        TMergeConnection merge(keys, 0);
        AssertJson(merge.ToJson(registry)["SortBy"], expected);
        AssertJson(merge.ToJson(registry)["SortColumns"], expected);

        TOrderedIUs<> partitions{b, a};
        TOpWindowFrame frame;
        frame.BeginKind = EWindowFrameBound::Preceding;
        frame.BeginValue = 3;
        frame.EndKind = EWindowFrameBound::Following;
        frame.EndValue = 0;
        TOpWindow window(read, ctx.Pos, TWindowIUs{}, partitions, keys, frame);
        const auto json = window.ToJson(0, registry);
        AssertJson(json["PartitionBy"], R"(["b","a, b"])");
        AssertJson(json["OrderBy"], expected);
        AssertJson(json["Frame"], R"({"Type":"Rows","Begin":{"Kind":"Preceding","Value":3},"End":{"Kind":"Following","Value":0}})");

        TOpWindow defaultWindow(read, ctx.Pos, TWindowIUs{}, TOrderedIUs<>{}, TSortIUs{}, TOpWindowFrame{});
        const auto defaults = defaultWindow.ToJson(0, registry);
        AssertJson(defaults["Frame"], R"({"Type":"Rows","Begin":{"Kind":"UnboundedPreceding"},"End":{"Kind":"CurrentRow"}})");
        UNIT_ASSERT(!defaults.Has("PartitionBy"));
        UNIT_ASSERT(!defaults.Has("OrderBy"));
    }

    Y_UNIT_TEST(AggregationAndFlags) {
        NTests::TIdTestContext ctx;
        const auto a = ctx.Id("a");
        const auto b = ctx.Id("b");
        const auto distinctCount = ctx.Id("distinct_count");
        const auto count = ctx.Id("count");
        auto& registry = ctx.Props.InfoUnitRegistry;
        registry.FinalizeDisplayNames({a, b, distinctCount, count});
        TAggregationIUs aggregations;
        aggregations.Add(distinctCount, TOpAggregationTraits{a, "count", true});
        aggregations.Add(count, TOpAggregationTraits{a, "count", false});
        TOrderedIUs<> keys{b, a};
        TOpAggregate aggregate(ctx.Read({a, b}), aggregations, keys, EOpPhase::Intermediate, false, ctx.Pos);
        aggregate.SetPushedToOlap();
        const auto json = aggregate.ToJson(0, registry);
        AssertJson(json["GroupBy"], R"(["b","a"])");
        AssertJson(json["Aggregation"], R"([
            {"Output":"distinct_count","Function":"count","Arguments":["a"],"Distinct":true},
            {"Output":"count","Function":"count","Arguments":["a"],"Distinct":false}
        ])");
        UNIT_ASSERT(GetBoolField(json, "Pushdown"));
        TUnionAllConnection parallel(0, true);
        UNIT_ASSERT(GetBoolField(parallel.ToJson(registry), "Parallel"));
        TUnionAllConnection sequential(0, false);
        UNIT_ASSERT(!sequential.ToJson(registry).Has("Parallel"));
    }

    Y_UNIT_TEST(ReadRangeAndLookupPrefix) {
        NTests::TIdTestContext ctx;
        const auto a = ctx.Id("a");
        auto& registry = ctx.Props.InfoUnitRegistry;
        registry.FinalizeDisplayNames({a});
        auto read = ctx.Read({a});
        read->RangeInfo.emplace();
        read->RangeInfo->ExpectedMaxRanges = 17;
        const auto json = read->ToJson(0, registry);
        UNIT_ASSERT_VALUES_EQUAL(json["ReadRangesExpectedSize"].GetUIntegerSafe(), 17);
        UNIT_ASSERT_VALUES_EQUAL(json["Path"].GetStringSafe(), "/Root/table");

        TOpTableLookup::TLookupKeys keys{{a, "a"}};
        TOpTableLookup::TLookupKeyPrefix prefix;
        prefix.Columns = {"z", "x, y"};
        const auto* keyType = ctx.ExprCtx.MakeType<TDataExprType>(EDataSlot::Int32);
        prefix.PointsItemType = ctx.ExprCtx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
            ctx.ExprCtx.MakeType<TItemExprType>("z", keyType),
            ctx.ExprCtx.MakeType<TItemExprType>("x, y", keyType)
        });
        const auto* pointsType = ctx.ExprCtx.MakeType<TListExprType>(prefix.PointsItemType);
        prefix.Points = ctx.ExprCtx.NewCallable(ctx.Pos, "List", {ExpandType(ctx.Pos, *pointsType, ctx.ExprCtx)});
        TOpTableLookup lookup(read, ctx.Pos, read->TableCallable, TUnorderedIUs{a}, keys, "Inner", std::nullopt, prefix);
        AssertJson(lookup.ToJson(0, registry)["LookupKeyPrefix"], R"(["z","x, y"])");
        auto empty = ctx.Read({});
        AssertJson(empty->ToJson(0, registry)["Columns"], "[]");
    }
}

} // namespace NKikimr::NKqp
