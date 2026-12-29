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
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/aclib/aclib.h>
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
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/string/split.h>

#include <algorithm>
#include <array>
#include <ctime>
#include <optional>
#include <regex>
#include <fstream>
#include <utility>

// These headers import NKikimr::NKqp into the global namespace, so include them last
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_aggregation_builder.h>
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_join_builder.h>

#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>

namespace NKikimr::NKqp {
namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;
using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYql::NNodes;
using namespace NStat;
using namespace NKikimr::NKqp::NYqlTests;

// Returns the `request` object of the [REQ_JSON] completed record whose query text contains `marker`.
std::optional<NJson::TJsonValue> FindReqJsonCompleted(TStringBuf logs, TStringBuf marker) {
    constexpr TStringBuf fieldPrefix = "requestJson=";
    for (TStringBuf line : StringSplitter(logs).Split('\n')) {
        const auto pos = line.find(fieldPrefix);
        if (!line.Contains("[REQ_JSON]") || pos == TStringBuf::npos) {
            continue;
        }
        std::string::size_type valuePos = pos + fieldPrefix.size();
        const auto value = NActors::NStructuredLog::TTextWriter::UnescapeFieldValue(TString(line), valuePos);
        NJson::TJsonValue json;
        if (!value || !NJson::ReadJsonTree(*value, &json, /*throwOnError=*/false)) {
            continue;
        }
        const auto& request = json["request"];
        if (request["event"].GetStringSafe("") == "completed" && request["data"].GetStringSafe("").Contains(marker)) {
            return request;
        }
    }
    return std::nullopt;
}

void CreateSimpleTable(TKikimrRunner &kikimr) {
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto result = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/t1` (
            a Int64 NOT NULL,
	            b Int64,
            c Int64,
            primary key(a)
        );
    )").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

bool HasFallbackIssue(const NYdb::NIssue::TIssues& issues) {
    for (const auto& issue : issues) {
        if (issue.GetSeverity() == NYdb::NIssue::ESeverity::Info &&
            issue.GetMessage().find("Compilation with the new RBO failed") != std::string::npos)
        {
            return true;
        }
    }
    return false;
}

void TestFallbackToYql(bool fallbackToYqlEnabled, const std::vector<std::string>& queries,
                       const std::vector<std::pair<ui32, ui32>>& expectedCompileCounters, const std::vector<bool>& expectedResult,
                       NQuery::EExecMode execMode) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnDML(false);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(fallbackToYqlEnabled);

    TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
    CreateSimpleTable(kikimr);

    std::pair<ui32, ui32> intermediateResult{0, 0};
    for (ui32 i = 0; i < queries.size(); ++i) {
        auto queryClient = kikimr.GetQueryClient();
        const auto& query = queries[i];
        auto session = queryClient.GetSession().GetValueSync().GetSession();
        auto result =
            session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(execMode))
                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), expectedResult[i], result.GetIssues().ToString());

        const bool expectedFallbackIssue = fallbackToYqlEnabled && expectedCompileCounters[i].second == 1;
        UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), expectedFallbackIssue,
                                   result.GetIssues().ToString());

        intermediateResult.first += expectedCompileCounters[i].first;
        intermediateResult.second += expectedCompileCounters[i].second;
        UNIT_ASSERT_VALUES_EQUAL(GetNewRBOCompileCounters(kikimr), intermediateResult);
    }
}

std::vector<std::string> GetQueriesToTestFallbackToYql() {
    std::vector<std::string> queries = {
        // INSERT ... VALUES is compiled by the new RBO without fallback.
        R"(
            INSERT INTO `/Root/t1` (a, b, c) VALUES (1, 2, 3);
        )",
        // Simple supported query in new RBO.
        R"(
            select t1.a from `/Root/t1` as t1;
        )",
        // Simple query with a fallback pragma
        R"(
            PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true';
            select t1.a from `/Root/t1` as t1;
        )"
    };

    return queries;
}

std::vector<std::pair<ui32, ui32>> GetCompileCountersToTestFallbackToYql() {
    // Represents the number of successes and fails for each query with new RBO compiler pipeline.
    std::vector<std::pair<ui32, ui32>> expectedCompileCounters = {
        {1, 0},
        {1, 0},
        {0, 1}
    };

    return expectedCompileCounters;
}

void TestLegacyOptimizerWithStats(const TString& query, bool fallbackEnabled, bool profile) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(fallbackEnabled);
    appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
    CreateSimpleTable(kikimr);

    TValueBuilder rows;
    rows.BeginList();
    for (i64 key : {1, 2}) {
        rows.AddListItem().BeginStruct()
            .AddMember("a").Int64(key)
            .AddMember("b").Int64(key + 1)
            .AddMember("c").Int64(key + 2)
            .EndStruct();
    }
    rows.EndList();
    auto upsert = kikimr.GetTableClient().BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
    UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

    auto queryClient = kikimr.GetQueryClient();
    auto session = queryClient.GetSession().GetValueSync().GetSession();
    const auto countersBefore = GetNewRBOCompileCounters(kikimr);
    for (bool fromCache : {false, true}) {
        auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().StatsMode(profile ? NQuery::EStatsMode::Profile : NQuery::EStatsMode::Full))
            .ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        UNIT_ASSERT(result.GetStats().has_value());
        UNIT_ASSERT(result.GetStats()->GetPlan().has_value());

        const TString plan = *result.GetStats()->GetPlan();
        NJson::TJsonValue json;
        UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &json, true), plan);
        UNIT_ASSERT_C(json.Has("SimplifiedPlan"), plan);
        UNIT_ASSERT_VALUES_EQUAL(json["Plan"]["Node Type"].GetStringSafe(), "Query");
        UNIT_ASSERT_VALUES_EQUAL(json["Plan"]["Stats"]["Compilation"]["FromCache"].GetBooleanSafe(), fromCache);
    }

    const auto countersAfter = GetNewRBOCompileCounters(kikimr);
    UNIT_ASSERT_VALUES_EQUAL(countersAfter.first, countersBefore.first);
    UNIT_ASSERT_VALUES_EQUAL(countersAfter.second, countersBefore.second + (fallbackEnabled ? 1 : 0));
}

// Compiles `queryCount` distinct queries and returns how many of them the new RBO compiled.
ui32 CountNewRBOCompilations(bool enableNewRbo, double newRboRolloutRatio, ui32 queryCount) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(enableNewRbo);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
    appConfig.MutableTableServiceConfig()->SetNewRBORolloutRatio(newRboRolloutRatio);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
    TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
    CreateSimpleTable(kikimr);

    auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
    const auto countersBefore = GetNewRBOCompileCounters(kikimr);
    for (ui32 i = 0; i < queryCount; ++i) {
        // Each text misses the compile cache, so each query gets its own draw.
        const TString query = Sprintf("SELECT a FROM `/Root/t1` WHERE a = %u;", i);
        auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
    }

    const auto countersAfter = GetNewRBOCompileCounters(kikimr);
    UNIT_ASSERT_VALUES_EQUAL(countersAfter.second, countersBefore.second);
    return countersAfter.first - countersBefore.first;
}

} // namespace

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYqlTests;

Y_UNIT_TEST_SUITE(KqpRboYql) {

    Y_UNIT_TEST_QUAD(ColumnTableDataQuery, NewRbo, AllowOlapDataQuery) {
        for (bool fallbackToYql : {false, true}) {
            NKikimrConfig::TAppConfig appConfig;
            auto* config = appConfig.MutableTableServiceConfig();
            config->SetEnableNewRBO(NewRbo);
            config->SetEnableFallbackToYqlOptimizer(fallbackToYql);
            config->SetAllowOlapDataQuery(AllowOlapDataQuery);
            TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto schema = tableSession.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/column_table` (
                    a Int64 NOT NULL,
                    PRIMARY KEY (a)
                ) WITH (STORE = COLUMN);
            )").GetValueSync();
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = tableSession.ExecuteDataQuery("SELECT a FROM `/Root/column_table`;",
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(),
                AllowOlapDataQuery ? EStatus::SUCCESS : EStatus::PRECONDITION_FAILED,
                result.GetIssues().ToString());
            if (!AllowOlapDataQuery) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    "Data manipulation queries with column-oriented tables are supported only by API QueryService.");
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + (NewRbo && AllowOlapDataQuery ? 1 : 0));
            UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + (NewRbo && !AllowOlapDataQuery ? 1 : 0));

            // QueryService continues to accept column tables without the DataQuery opt-in.
            auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto queryResult = querySession.ExecuteQuery("SELECT a FROM `/Root/column_table`;",
                NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
            UNIT_ASSERT_C(!HasFallbackIssue(queryResult.GetIssues()), queryResult.GetIssues().ToString());
            const auto afterQuery = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(afterQuery.first, after.first + (NewRbo ? 1 : 0));
            UNIT_ASSERT_VALUES_EQUAL(afterQuery.second, after.second);
        }
    }

    Y_UNIT_TEST_QUAD(PgTypeFallback, NativeParser, Retry) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(NativeParser);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(Retry);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetDisablePgCompatibility(false).SetWithSampleTables(false));
        auto db = kikimr.GetQueryClient();
        auto schema = db.ExecuteQuery("CREATE TABLE flags (id Int64 NOT NULL, flag PgBool, PRIMARY KEY (id));",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        auto write = db.ExecuteQuery("UPSERT INTO flags (id, flag) VALUES (1, PgBool(true)), (2, PgBool(true));",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        // An unused PG column must not force a native projection to fall back.
        auto keys = db.ExecuteQuery("SELECT DISTINCT id FROM flags;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(keys.IsSuccess(), keys.GetIssues().ToString());
        UNIT_ASSERT_C(!HasFallbackIssue(keys.GetIssues()), keys.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(keys.GetResultSet(0).RowsCount(), 2);

        const auto checkFallback = [&](const TString& query, ui64 expectedRows) {
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            const auto issues = result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), Retry, query << ": " << issues);
            UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), Retry, query << ": " << issues);
            UNIT_ASSERT_STRING_CONTAINS(issues, "PG types in SELECT require the YQL optimizer");
            if (Retry) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), expectedRows);
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(after.first, before.first);
            UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + 1);
        };
        checkFallback("SELECT DISTINCT flag FROM flags;", 1);
        checkFallback("SELECT * FROM flags;", 2);
        checkFallback("SELECT id FROM flags WHERE flag IS NOT NULL;", 2);
        checkFallback("SELECT PgInt2(1);", 1);
    }

    Y_UNIT_TEST_QUAD(SearchFunctionFallback, NativeParser, Retry) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(NativeParser);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(Retry);
        config->SetEnableHybridSearch(true);
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableJsonIndex(true);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetFeatureFlags(flags).SetWithSampleTables(false));
        auto db = kikimr.GetQueryClient();
        auto setup = db.ExecuteQuery(R"(
            CREATE TABLE row_docs (id Int64 NOT NULL, doc JsonDocument, text Utf8, emb String, PRIMARY KEY(id));
            CREATE TABLE column_docs (id Int64 NOT NULL, doc JsonDocument, PRIMARY KEY(id))
                PARTITION BY HASH(id) WITH (STORE = COLUMN);
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        const auto check = [&](const TString& query, TStringBuf reason = {}) {
            const bool rejected = !reason.empty();
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            const auto issues = result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), !rejected || Retry, query << ": " << issues);
            UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), rejected && Retry, query << ": " << issues);
            if (rejected) {
                UNIT_ASSERT_STRING_CONTAINS(issues, reason);
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + !rejected, query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second + rejected, query);
        };

        constexpr TStringBuf json = "JSON functions on row tables";
        check("SELECT id FROM row_docs WHERE JSON_EXISTS(doc, '$.x');", json);
        check("SELECT JSON_VALUE(doc, '$.x') FROM row_docs;", json);
        check("SELECT JSON_QUERY(doc, '$.x') FROM row_docs;", json);
        check("SELECT JSON_VALUE(doc, '$.x') FROM (SELECT doc FROM row_docs);", json);
        check("SELECT doc FROM row_docs;");
        check(R"(SELECT JSON_VALUE(Json('{"x":1}'), '$.x');)");
        check("SELECT JSON_VALUE(doc, '$.x'), JSON_QUERY(doc, '$.x') FROM column_docs WHERE JSON_EXISTS(doc, '$.x');");
        check("SELECT id FROM row_docs UNION ALL SELECT id FROM column_docs WHERE JSON_EXISTS(doc, '$.x');");
        check("SELECT JSON_VALUE(c.doc, '$.x') FROM row_docs AS r JOIN column_docs AS c ON r.id = c.id;");
        check("SELECT JSON_VALUE(r.doc, '$.x') FROM row_docs AS r JOIN column_docs AS c ON r.id = c.id;", json);

        const TString target = "$q = Knn::ToBinaryStringFloat([1.0f, 0.0f]); ";
        check(target + "SELECT Knn::CosineDistance(emb, $q) FROM row_docs;");
        check(target + "SELECT id, Knn::CosineDistance(emb, $q) AS distance FROM row_docs ORDER BY id LIMIT 3;");
        check(target + "SELECT id FROM row_docs ORDER BY Knn::CosineDistance(emb, $q) LIMIT 3;", "Vector search");
        check(target + "SELECT id, Knn::CosineDistance(emb, $q) AS distance FROM row_docs ORDER BY distance LIMIT 3;", "Vector search");

        if (!Retry) {
            // Check the new RBO rejection independently of the YQL optimizer's index requirements.
            check(target + R"(
                SELECT id FROM row_docs ORDER BY HybridRank(FullTextScore(text, 'cats'), Knn::CosineDistance(emb, $q)) LIMIT 3;
            )", "HybridRank requires the YQL optimizer");

            auto indexed = db.ExecuteQuery(R"(
                CREATE TABLE indexed_docs (
                    id Uint64 NOT NULL, doc JsonDocument, emb String, PRIMARY KEY(id),
                    INDEX by_doc GLOBAL USING json ON (doc),
                    INDEX by_emb GLOBAL USING vector_kmeans_tree ON (emb)
                        WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2)
                );
            )", NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(indexed.IsSuccess(), indexed.GetIssues().ToString());
            // No JSON predicate or distance expression can trigger the function checks here.
            check("SELECT id FROM indexed_docs VIEW by_doc;", "JSON index reads");
            check("SELECT id FROM indexed_docs VIEW by_emb;", "Vector index reads");
        }
    }

    Y_UNIT_TEST(RowTableFallbackDefaults) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        const bool fallbackOnRowTables = settings.AppConfig.GetTableServiceConfig().GetEnableFallbackOnRowTables();
        TKikimrRunner kikimr(settings.SetWithSampleTables(false));
        CreateSimpleTable(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();

        auto write = session.ExecuteQuery("INSERT INTO `/Root/t1` (a, b) VALUES (1, 10);",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(write.GetIssues().ToString(), "Fallback due to DML fallback flag");

        const auto before = GetNewRBOCompileCounters(kikimr);
        auto read = session.ExecuteQuery("SELECT a FROM `/Root/t1` WHERE b = 10;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(read.GetIssues()), fallbackOnRowTables, read.GetIssues().ToString());
        if (fallbackOnRowTables) {
            UNIT_ASSERT_STRING_CONTAINS(read.GetIssues().ToString(), "Fallback due to row table flag");
        }
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[1]]");
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + (fallbackOnRowTables ? 0 : 1));
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + (fallbackOnRowTables ? 1 : 0));

        auto multi = session.ExecuteQuery("SELECT a FROM `/Root/t1` WHERE a = 1; SELECT a FROM `/Root/t1` WHERE a = 1;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(multi.IsSuccess(), multi.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(multi.GetIssues().ToString(),
            fallbackOnRowTables ? "Fallback due to row table flag" : "Fallback due to multiple statements flag");
        UNIT_ASSERT_VALUES_EQUAL(multi.GetResultSets().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(multi.GetResultSet(0)), "[[1]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(multi.GetResultSet(1)), "[[1]]");
    }

    Y_UNIT_TEST_TWIN(RowTableFallback, FallbackOnRowTables) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(FallbackOnRowTables);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnDML(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query, bool expectFallback) {
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), expectFallback,
                query << ": " << result.GetIssues().ToString());
            if (expectFallback) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Fallback due to row table flag");
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + (expectFallback ? 0 : 1), query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second + (expectFallback ? 1 : 0), query);
            return result;
        };

        // A values-only write does not read a row table and must stay on the new RBO.
        execute("INSERT INTO `/Root/t1` (a, b) VALUES (1, 10), (2, 20), (3, 30);", false);

        auto selected = execute("SELECT a FROM `/Root/t1` WHERE b >= 20 ORDER BY a;", FallbackOnRowTables);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(selected.GetResultSet(0)), "[[2];[3]]");

        // Predicate writes import their input through RewriteReadOrEffectInput.
        execute("UPDATE `/Root/t1` SET b = b + 1 WHERE b >= 20;", FallbackOnRowTables);
        auto updated = execute("SELECT a, b FROM `/Root/t1` ORDER BY a;", FallbackOnRowTables);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(updated.GetResultSet(0)), "[[1;[10]];[2;[21]];[3;[31]]]");

        execute("DELETE FROM `/Root/t1` WHERE b >= 30;", FallbackOnRowTables);
        // Use distinct query text so verification also exercises compilation, not the cache.
        auto remaining = execute("SELECT a, b FROM `/Root/t1` ORDER BY a DESC;", FallbackOnRowTables);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(remaining.GetResultSet(0)), "[[2;[21]];[1;[10]]]");
    }

    // FIXME: SQL translation moves ORDER BY to the named SELECT wrapper but leaves
    // LIMIT/OFFSET on its input. Once ExtractLimit and ExtractOffset read them from
    // TYqlSelectNode, require these results on the new RBO without fallback.
    Y_UNIT_TEST_TWIN(NamedSelectOrderByLimit, FallbackToYql) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(FallbackToYql);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);
        auto db = kikimr.GetTableClient();
        const auto execute = [&](const TString& query) {
            // A compilation failure with retries disabled invalidates the session.
            auto session = db.CreateSession().GetValueSync().GetSession();
            return session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        };
        auto seed = execute("INSERT INTO t1 (a, b) VALUES (1, 20), (2, 30), (3, 10);");
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        const TVector<std::pair<TString, TString>> cases = {
            {R"(
                $max_key = (SELECT a FROM t1 ORDER BY a DESC LIMIT 1);
                SELECT $max_key ?? 0;
            )", "[[3]]"},
            {R"(
                $page = SELECT * FROM t1 ORDER BY b LIMIT 1 OFFSET 1;
                SELECT a FROM $page;
            )", "[[1]]"},
            // Common subexpression elimination can share the input of these two SELECTs.
            {R"(
                $any = (SELECT a FROM t1 LIMIT 1);
                $highest = (SELECT a FROM t1 ORDER BY a DESC LIMIT 1);
                SELECT ($any IS NOT NULL), $highest ?? 0;
            )", "[[%true;3]]"},
        };
        for (const auto& [query, expected] : cases) {
            auto result = execute(query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), FallbackToYql, query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(HasFallbackIssue(result.GetIssues()), FallbackToYql);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "cannot preserve ORDER BY before LIMIT");
            if (FallbackToYql) {
                UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, query);
            }
        }

        // A user-written subquery may limit its rows before the outer sort.
        const TVector<std::pair<TString, TString>> supported = {
            {"SELECT * FROM (SELECT a FROM t1 LIMIT 3) ORDER BY a DESC;", "[[3];[2];[1]]"},
            {"SELECT * FROM (SELECT a FROM t1 ORDER BY a LIMIT 2) AS s ORDER BY a DESC;", "[[2];[1]]"},
            {"SELECT a FROM t1 ORDER BY a DESC LIMIT 1;", "[[3]]"},
        };
        for (const auto& [query, expected] : supported) {
            auto result = execute(query);
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_C(!HasFallbackIssue(result.GetIssues()), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, query);
        }
    }

    Y_UNIT_TEST_TWIN(HiddenRowIdInSetOperations, FallbackToYql) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(FallbackToYql);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        const auto execute = [&](const TString& query) {
            auto session = db.CreateSession().GetValueSync().GetSession();
            return session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
        };
        const TString first = "SELECT * FROM (SELECT 1 AS k, 10 AS __ydb_row_id) AS a ";
        const TString second = "SELECT * FROM (SELECT 1 AS k, 20 AS __ydb_row_id) AS b";
        const auto all = execute(first + "UNION ALL " + second + ";");
        UNIT_ASSERT_C(all.IsSuccess(), all.GetIssues().ToString());
        UNIT_ASSERT(!HasFallbackIssue(all.GetIssues()));
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(all.GetResultSet(0)), "[[1];[1]]");

        const TString without = "SELECT * WITHOUT x FROM (SELECT 2 AS k, 20 AS __ydb_row_id, 3 AS x) AS b ";
        for (const auto& query : {first + "UNION ALL " + without, without + "UNION ALL " + first}) {
            const auto result = execute(query + "ORDER BY k;");
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(!HasFallbackIssue(result.GetIssues()));
            const auto rows = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rows.GetColumnsMeta().front().Name, "k");
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(rows), "[[1];[2]]");
        }

        const auto distinct = execute(first + "UNION " + second + ";");
        const auto mixed = execute("SELECT 1 AS k, 10 AS __ydb_row_id UNION ALL " + second + ";");
        // The same hidden name occupies different slots in [A, __ydb_row_id] and [__ydb_row_id, k].
        const TString left = "SELECT * FROM (SELECT Just(1) AS A, 10 AS __ydb_row_id) AS l UNION ALL ";
        const auto misaligned = execute(left + "SELECT * FROM (SELECT Just(20) AS __ydb_row_id, 2 AS k) AS r;");
        const auto nested = execute("SELECT COALESCE(k, -1) AS v FROM (" + left +
            "SELECT * WITHOUT x FROM (SELECT Just(20) AS __ydb_row_id, 2 AS k, 3 AS x) AS r) AS d ORDER BY v;");
        for (const auto* result : {&distinct, &mixed, &misaligned, &nested}) {
            UNIT_ASSERT_VALUES_EQUAL_C(result->IsSuccess(), FallbackToYql, result->GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(HasFallbackIssue(result->GetIssues()), FallbackToYql);
            UNIT_ASSERT_STRING_CONTAINS(result->GetIssues().ToString(), "cannot preserve hidden columns");
        }
        if (FallbackToYql) {
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(distinct.GetResultSet(0)), "[[1]]");
            UNIT_ASSERT_VALUES_EQUAL(mixed.GetResultSet(0).ColumnsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(misaligned.GetResultSet(0).ColumnsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(nested.GetResultSet(0)), "[[-1];[2]]");
        }
    }

    Y_UNIT_TEST_QUAD(ViewIndexRowTableFallback, FallbackOnRowTables, FallbackToYql) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(FallbackToYql);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(FallbackOnRowTables);
        // Fixture inserts must compile even when legacy retry is disabled.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnDML(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto inserted = session.ExecuteQuery(
            "INSERT INTO `/Root/t1` (a, b, c) VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto indexed = tableSession.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/t1` ADD INDEX idx_b GLOBAL ON (b);").GetValueSync();
        UNIT_ASSERT_C(indexed.IsSuccess(), indexed.GetIssues().ToString());

        const std::vector<std::pair<TString, TString>> cases = {
            // Covering and non-covering reads, with and without index ranges.
            {"SELECT a FROM `/Root/t1` VIEW idx_b WHERE b = 20;", "[[2]]"},
            {"SELECT a, c FROM `/Root/t1` VIEW idx_b WHERE b = 20;", "[[2;[200]]]"},
            {"SELECT a FROM `/Root/t1` VIEW idx_b ORDER BY a;", "[[1];[2];[3]]"},
            {"SELECT a, c FROM `/Root/t1` VIEW idx_b ORDER BY a;", "[[1;[100]];[2;[200]];[3;[300]]]"},
        };
        for (const auto& [query, expected] : cases) {
            auto readSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto selected = readSession.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(selected.IsSuccess(), query << ": " << selected.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(selected.GetIssues()), FallbackOnRowTables,
                query << ": " << selected.GetIssues().ToString());
            if (FallbackOnRowTables) {
                UNIT_ASSERT_STRING_CONTAINS(selected.GetIssues().ToString(), "Fallback due to row table flag");
            }
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(selected.GetResultSet(0)), expected, query);
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + (FallbackOnRowTables ? 0 : 1), query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second + (FallbackOnRowTables ? 1 : 0), query);
        }
    }

    Y_UNIT_TEST(RowTableFallbackPreservesTempTables) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(true);
        appConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetEnableTempTables(true));

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto created = session.ExecuteQuery(R"(
            CREATE TEMP TABLE Temp (
                Key Uint64 NOT NULL,
                PRIMARY KEY (Key)
            );
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        // The first read in this fresh session must compile and retain the session mapping on retry.
        const auto before = GetNewRBOCompileCounters(kikimr);
        auto selected = session.ExecuteQuery("SELECT Key FROM Temp;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(selected.IsSuccess(), selected.GetIssues().ToString());
        UNIT_ASSERT_C(HasFallbackIssue(selected.GetIssues()), selected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(selected.GetIssues().ToString(), "Fallback due to row table flag");
        UNIT_ASSERT_VALUES_EQUAL(selected.GetResultSets().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(selected.GetResultSet(0).RowsCount(), 0);
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + 1);
    }

    Y_UNIT_TEST_TWIN(RowTableFallbackEnablesYqlRetry, FallbackOnRowTables) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(FallbackOnRowTables);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto before = GetNewRBOCompileCounters(kikimr);
        auto selected = session.ExecuteQuery("SELECT a FROM `/Root/t1`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(selected.IsSuccess(), selected.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(selected.GetIssues()), FallbackOnRowTables, selected.GetIssues().ToString());
        if (FallbackOnRowTables) {
            UNIT_ASSERT_STRING_CONTAINS(selected.GetIssues().ToString(), "Fallback due to row table flag");
        }
        UNIT_ASSERT_VALUES_EQUAL(selected.GetResultSets().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(selected.GetResultSet(0).RowsCount(), 0);
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + (FallbackOnRowTables ? 0 : 1));
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + (FallbackOnRowTables ? 1 : 0));
    }

    Y_UNIT_TEST_QUAD(DetailedFallbackFlagsEnableYqlRetry, FallbackOnDML, FallbackOnMultipleStatements) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnDML(FallbackOnDML);
        config->SetEnableFallbackOnMultipleStatements(FallbackOnMultipleStatements);
        config->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query, bool expectFallback, const TString& reason) {
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), expectFallback,
                query << ": " << result.GetIssues().ToString());
            if (expectFallback) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), reason);
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + (expectFallback ? 0 : 1), query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second + (expectFallback ? 1 : 0), query);
            return result;
        };

        execute("INSERT INTO `/Root/t1` (a, b, c) VALUES (1, 2, 3);",
            FallbackOnDML, "Fallback due to DML fallback flag");
        auto selected = execute("SELECT a FROM `/Root/t1`; SELECT b FROM `/Root/t1`;",
            FallbackOnMultipleStatements, "Fallback due to multiple statements flag");
        UNIT_ASSERT_VALUES_EQUAL(selected.GetResultSets().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(selected.GetResultSet(0)), "[[1]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(selected.GetResultSet(1)), "[[[2]]]");
    }

    Y_UNIT_TEST(RowTableFallbackLeavesColumnTablesOnNewRBO) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(true);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/column_table` (
                a Int64 NOT NULL,
                PRIMARY KEY (a)
            ) WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto before = GetNewRBOCompileCounters(kikimr);
        auto result = session.ExecuteQuery("SELECT a FROM `/Root/column_table`;", NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_C(!HasFallbackIssue(result.GetIssues()), result.GetIssues().ToString());
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 1);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST_TWIN(QualifiedStarSubqueryWithStats, FallbackOnRowTables) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(FallbackOnRowTables);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();

        auto schemeResult = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `doc` (
                `id` String,
                `flag` Bool,
                PRIMARY KEY (`id`)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct()
            .AddMember("id").String("disabled")
            .AddMember("flag").Bool(false)
            .EndStruct();
        rows.AddListItem().BeginStruct()
            .AddMember("id").String("enabled")
            .AddMember("flag").Bool(true)
            .EndStruct();
        rows.EndList();

        auto upsertResult = tableClient.BulkUpsert("/Root/doc", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        const auto compileCountersBefore = GetNewRBOCompileCounters(kikimr);
        auto result = querySession.ExecuteQuery(R"(
            SELECT `d`.`id` FROM (SELECT `d_src`.* FROM `doc` AS `d_src` WHERE `d_src`.`flag`) AS `d`;
        )",
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)
        ).ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(HasFallbackIssue(result.GetIssues()), FallbackOnRowTables, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[["enabled"]]])");
        UNIT_ASSERT_C(result.GetStats().has_value(), "Missing full query statistics");
        UNIT_ASSERT_C(result.GetStats()->GetPlan().has_value(), "Missing query plan in full statistics");

        const auto plan = TString{*result.GetStats()->GetPlan()};
        NJson::TJsonValue planJson;
        UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
        UNIT_ASSERT_C(planJson.GetMapSafe().contains("SimplifiedPlan"), plan);
        const auto& planRoot = planJson.GetMapSafe().at("Plan").GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL_C(planRoot.at("Node Type").GetStringSafe(), "Query", plan);
        UNIT_ASSERT_C(planRoot.contains("Stats"), plan);

        const auto compileCountersAfter = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(compileCountersAfter.first, compileCountersBefore.first + (FallbackOnRowTables ? 0 : 1));
        UNIT_ASSERT_VALUES_EQUAL(compileCountersAfter.second, compileCountersBefore.second + (FallbackOnRowTables ? 1 : 0));
    }

    Y_UNIT_TEST(ReqJsonLogsActualOptimizer) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnDML(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TCapturedLog logs(/* appendNewline */ true);
        auto settings = NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetLogCapture(logs);
        // Successful queries are logged to [REQ_JSON] at DEBUG.
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_REQUEST, NActors::NLog::PRI_DEBUG);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;

        TKikimrRunner kikimr(settings);
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();

        auto schemeResult = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `doc` (
                `id` String,
                `flag` Bool,
                PRIMARY KEY (`id`)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        // Log records are written asynchronously, so wait for the one of the query marked with `marker`.
        const auto getCompletedRequest = [&](TStringBuf marker) -> NJson::TJsonValue {
            const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
            while (true) {
                const TString text = logs.Snapshot();

                if (auto request = FindReqJsonCompleted(text, marker)) {
                    UNIT_ASSERT_C(request->Has("used_new_rbo"), request->GetStringRobust());
                    return std::move(*request);
                }

                UNIT_ASSERT_C(TInstant::Now() < deadline, "No [REQ_JSON] record for " << marker << " in logs:\n" << text);
                Sleep(TDuration::MilliSeconds(100));
            }
        };

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();

        auto newRboResult = querySession.ExecuteQuery(R"(
            /* req-json-new-rbo */
            SELECT `d`.`id` FROM (SELECT `d_src`.* FROM `doc` AS `d_src` WHERE `d_src`.`flag`) AS `d`;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(newRboResult.IsSuccess(), newRboResult.GetIssues().ToString());
        const auto newRboRequest = getCompletedRequest("req-json-new-rbo");
        UNIT_ASSERT_C(newRboRequest["used_new_rbo"].GetBooleanSafe(), newRboRequest.GetStringRobust());

        // Force a retry for writes independently of which SELECT forms the new RBO supports.
        auto fallbackResult = querySession.ExecuteQuery(R"(
            /* req-json-fallback */
            UPSERT INTO `doc` (`id`, `flag`) VALUES ('logged', true);
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(fallbackResult.IsSuccess(), fallbackResult.GetIssues().ToString());
        UNIT_ASSERT_C(HasFallbackIssue(fallbackResult.GetIssues()), fallbackResult.GetIssues().ToString());
        const auto fallbackRequest = getCompletedRequest("req-json-fallback");
        UNIT_ASSERT_C(!fallbackRequest["used_new_rbo"].GetBooleanSafe(), fallbackRequest.GetStringRobust());

        auto allNewRboResult = querySession.ExecuteQuery(R"(
            /* req-json-all-new-rbo */
            SELECT `id` FROM `doc` WHERE `flag`;
            SELECT `id` FROM `doc` WHERE NOT `flag`;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(allNewRboResult.IsSuccess(), allNewRboResult.GetIssues().ToString());
        const auto allNewRboRequest = getCompletedRequest("req-json-all-new-rbo");
        UNIT_ASSERT_C(allNewRboRequest["used_new_rbo"].GetBooleanSafe(), allNewRboRequest.GetStringRobust());

        // Both statements are compiled together, so the write triggers a retry for the entire query.
        auto mixedResult = querySession.ExecuteQuery(R"(
            /* req-json-mixed */
            SELECT `id` FROM `doc` WHERE `flag`;
            UPSERT INTO `doc` (`id`, `flag`) VALUES ('logged', true);
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(mixedResult.IsSuccess(), mixedResult.GetIssues().ToString());
        UNIT_ASSERT_C(HasFallbackIssue(mixedResult.GetIssues()), mixedResult.GetIssues().ToString());
        const auto mixedRequest = getCompletedRequest("req-json-mixed");
        UNIT_ASSERT_C(!mixedRequest["used_new_rbo"].GetBooleanSafe(), mixedRequest.GetStringRobust());
    }

    Y_UNIT_TEST(FallbackToYqlEnabled) {
        // All queries should succeded because fallback to yql is enabled.
        const std::vector<bool> expectedResult{true, true, true};
        TestFallbackToYql(/*fallbackToYqlEnabled=*/true, GetQueriesToTestFallbackToYql(), GetCompileCountersToTestFallbackToYql(),
                          expectedResult, NQuery::EExecMode::Explain);
    }

    Y_UNIT_TEST(FallbackToYqlDisabled) {
        // Only the query forcing legacy optimization fails when fallback is disabled.
        const std::vector<bool> expectedResult{true, true, false};
        TestFallbackToYql(/*fallbackToYqlEnabled=*/false, GetQueriesToTestFallbackToYql(), GetCompileCountersToTestFallbackToYql(),
                          expectedResult, NQuery::EExecMode::Explain);
    }

    Y_UNIT_TEST(FallbackToYqlEnabledExecute) {
        // All queries should succeded because fallback to yql is enabled.
        const std::vector<bool> expectedResult{true, true, true};
        TestFallbackToYql(/*fallbackToYqlEnabled=*/true, GetQueriesToTestFallbackToYql(), GetCompileCountersToTestFallbackToYql(),
                          expectedResult, NQuery::EExecMode::Execute);
    }

    Y_UNIT_TEST(GroupedDistinctFallsBackForUnsupportedHashKeys) {
        TestFallbackToYql(/*fallbackToYqlEnabled=*/true, {
            "INSERT INTO `/Root/t1` (a, b) VALUES (1, 2), (2, 3)",
            "SELECT DISTINCT NULL AS v FROM `/Root/t1` AS t GROUP BY t.b",
            "SELECT DISTINCT AsStruct(t.b AS v) AS s FROM `/Root/t1` AS t GROUP BY t.b",
        }, {{1, 0}, {0, 1}, {0, 1}}, {true, true, true}, NQuery::EExecMode::Execute);
    }

    Y_UNIT_TEST_TWIN(GroupedDistinctFallsBackForDiscardedStruct, ColumnStore) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(true);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        TString schema = R"(
            CREATE TABLE `/Root/t` (
                k Int64 NOT NULL, b Int64 NOT NULL, c Int64,
                PRIMARY KEY (k, b)
            )
        )";
        if (ColumnStore) {
            schema += " WITH (STORE = COLUMN)";
        }
        auto created = session.ExecuteQuery(schema, NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto inserted = session.ExecuteQuery("UPSERT INTO `/Root/t` (k, b, c) VALUES (9, 1, 0), (9, 2, -1)",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        // Both groups project ({v: 9}, 1), even though the outer query only reads x.
        auto result = session.ExecuteQuery(R"(
            SELECT COUNT(*) FROM (
                SELECT DISTINCT AsStruct(t.k AS v) AS s, t.b + SUM(t.c) AS x
                FROM `/Root/t` AS t GROUP BY t.k, t.b
            ) AS q WHERE q.x = 1;
        )", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_C(HasFallbackIssue(result.GetIssues()), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "New RBO cannot hash all projected columns for grouped SELECT DISTINCT");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[1u]]");
    }

    Y_UNIT_TEST_TWIN(SysViewNodes, NewRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetNodeCount(3));
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        const auto firstNode = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);
        const auto countersBefore = GetNewRBOCompileCounters(kikimr);

        const TVector<std::pair<TString, TString>> queries = {
            // The test runtime reports zero CPU threads; the sum must still be non-NULL.
            {"SELECT SUM(CpuThreads) FROM `/Root/.sys/nodes`;", "[[[0u]]]"},
            {"SELECT COUNT(*) FROM `/Root/.sys/nodes`;", "[[3u]]"},
            {"SELECT NodeId, Host FROM `/Root/.sys/nodes` ORDER BY NodeId;",
                Sprintf(R"([[[%du];["::1"]];[[%du];["::1"]];[[%du];["::1"]]])",
                    firstNode, firstNode + 1, firstNode + 2)},
            {Sprintf("SELECT NodeId FROM `/Root/.sys/nodes` WHERE NodeId = %du;", firstNode + 1),
                Sprintf("[[[%du]]]", firstNode + 1)},
            {Sprintf("SELECT NodeId FROM `/Root/.sys/nodes` WHERE NodeId > %du ORDER BY NodeId DESC;", firstNode),
                Sprintf("[[[%du]];[[%du]]]", firstNode + 2, firstNode + 1)},
            {Sprintf("SELECT SUM(CpuThreads), COUNT(*) FROM `/Root/.sys/nodes` WHERE NodeId > %du;", firstNode + 2),
                "[[#;0u]]"},
        };
        for (const auto& [query, expected] : queries) {
            auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, query);
        }

        auto scan = kikimr.GetTableClient().StreamExecuteScanQuery(queries.front().first).GetValueSync();
        UNIT_ASSERT_C(scan.IsSuccess(), scan.GetIssues().ToString());
        CompareYson(queries.front().second, StreamResultToYson(scan));

        const auto countersAfter = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(countersAfter.second, countersBefore.second);
        UNIT_ASSERT_VALUES_EQUAL(countersAfter.first - countersBefore.first, NewRbo ? queries.size() + 1 : 0);
    }

    Y_UNIT_TEST_TWIN(SemiJoinFallbackWithStats, Profile) {
        TestLegacyOptimizerWithStats(R"(
            SELECT l.a FROM `/Root/t1` AS l
            LEFT SEMI JOIN `/Root/t1` AS r ON l.b = r.a;
        )", /*fallbackEnabled=*/true, Profile);
    }

    Y_UNIT_TEST_TWIN(SamplingWithStatsUsesLegacyOptimizer, Profile) {
        // Sampling selects the legacy pipeline inside the host, without an
        // unsuccessful RBO compilation or an error-fallback retry.
        TestLegacyOptimizerWithStats(R"(
            SELECT a FROM `/Root/t1`
            WITH (sampling_rate="1", sampling_seed="42", sampling_memtable_stride="1")
            ORDER BY a LIMIT 1;
        )", /*fallbackEnabled=*/false, Profile);
    }

    Y_UNIT_TEST(FallbackToYqlDisabledExecute) {
        // Only the query forcing legacy optimization fails when fallback is disabled.
        const std::vector<bool> expectedResult{true, true, false};
        TestFallbackToYql(/*fallbackToYqlEnabled=*/false, GetQueriesToTestFallbackToYql(), GetCompileCountersToTestFallbackToYql(),
                          expectedResult, NQuery::EExecMode::Execute);
    }

    Y_UNIT_TEST(LeftSemiJoinWithNewRBODisabled) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        CreateSimpleTable(kikimr);

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto before = GetNewRBOCompileCounters(kikimr);
        // The legacy pipeline must report the missing column without attempting
        // NewRBO or reporting YqlSelect's unsupported LEFT SEMI JOIN diagnostic.
        auto result = session.ExecuteQuery(R"(
            SELECT l.missing_column
            FROM `/Root/t1` AS l
            LEFT SEMI JOIN `/Root/t1` AS r ON l.b = r.c;
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        const TString issues = result.GetIssues().ToString();
        UNIT_ASSERT_C(!result.IsSuccess(), issues);
        UNIT_ASSERT_STRING_CONTAINS(issues, "Member not found");
        UNIT_ASSERT_STRING_CONTAINS(issues, "missing_column");
        UNIT_ASSERT_C(!issues.Contains("RBO"), issues);
        UNIT_ASSERT_C(!issues.Contains("YqlSelect"), issues);
        UNIT_ASSERT_VALUES_EQUAL(GetNewRBOCompileCounters(kikimr), before);
    }

    Y_UNIT_TEST(NewRBORolloutRatioOneAlwaysUsesNewRBO) {
        UNIT_ASSERT_VALUES_EQUAL(CountNewRBOCompilations(/*enableNewRbo=*/true, /*newRboRolloutRatio=*/1.0, 8), 8);
    }

    Y_UNIT_TEST(NewRBORolloutRatioZeroNeverUsesNewRBO) {
        UNIT_ASSERT_VALUES_EQUAL(CountNewRBOCompilations(/*enableNewRbo=*/true, /*newRboRolloutRatio=*/0.0, 8), 0);
    }

    Y_UNIT_TEST(NewRBORolloutRatioIgnoredWhenNewRBODisabled) {
        UNIT_ASSERT_VALUES_EQUAL(CountNewRBOCompilations(/*enableNewRbo=*/false, /*newRboRolloutRatio=*/1.0, 8), 0);
    }

    // Disabled: non-deterministic. Ratio 0.5 makes each compilation a random draw, so the test
    // fails when all 64 compilations land on one optimizer (probability 2^-63).
    // Y_UNIT_TEST(NewRBORolloutRatioSplitsCompilations) {
    //     constexpr ui32 queryCount = 64;
    //     const ui32 newRbo = CountNewRBOCompilations(/*enableNewRbo=*/true, /*newRboRolloutRatio=*/0.5, queryCount);
    //     UNIT_ASSERT_C(newRbo > 0 && newRbo < queryCount, "new RBO compiled " << newRbo << " of " << queryCount);
    // }

}

} // namespace NKikimr::NKqp
