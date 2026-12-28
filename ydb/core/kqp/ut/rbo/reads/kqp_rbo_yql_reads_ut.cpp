#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>
#include <ydb/core/kqp/ut/olap/helpers/test_case.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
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

#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_plan_helpers.h>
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

void TestRangePushdown(bool columnTables) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
    appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);

    TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
    auto db = kikimr.GetTableClient();
    auto dbSession = db.CreateSession().GetValueSync().GetSession();

    TString schemaQ = R"(
        CREATE TABLE `/Root/t1` (
            a Int64 NOT NULL,
            b Int64 NOT NULL,
            c Int64,
            primary key(a, b)
        )
    )";

    if (columnTables) {
        schemaQ += R"(WITH (STORE = column))";
    }
    schemaQ += ";";

    auto schemaResult = dbSession.ExecuteSchemeQuery(schemaQ).GetValueSync();
    UNIT_ASSERT_C(schemaResult.IsSuccess(), schemaResult.GetIssues().ToString());

    schemaQ = R"(
        CREATE TABLE `/Root/t2` (
            a Int64 NOT NULL,
            b Int64 NOT NULL,
            c Int64,
            primary key(a, b)
        )
    )";
    if (columnTables) {
        schemaQ += R"(WITH (STORE = column))";
    }
    schemaQ += ";";

    schemaResult = dbSession.ExecuteSchemeQuery(schemaQ).GetValueSync();
    UNIT_ASSERT_C(schemaResult.IsSuccess(), schemaResult.GetIssues().ToString());

    NYdb::TValueBuilder rows;
    rows.BeginList();
    for (size_t i = 0; i < 10; ++i) {
        rows.AddListItem()
            .BeginStruct()
            .AddMember("a").Int64(i)
            .AddMember("b").Int64(i)
            .AddMember("c").Int64(i)
            .EndStruct();
    }
    rows.EndList();

    auto resultUpsert = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
    UNIT_ASSERT_C(resultUpsert.IsSuccess(), resultUpsert.GetIssues().ToString());

    NYdb::TValueBuilder rows1;
    rows1.BeginList();
    for (size_t i = 0; i < 10; ++i) {
        rows1.AddListItem()
            .BeginStruct()
            .AddMember("a").Int64(i)
            .AddMember("b").Int64(i)
            .AddMember("c").Int64(i)
            .EndStruct();
    }
    rows1.EndList();

    resultUpsert = db.BulkUpsert("/Root/t2", rows1.Build()).GetValueSync();
    UNIT_ASSERT_C(resultUpsert.IsSuccess(), resultUpsert.GetIssues().ToString());

    std::vector<std::string> results = {
        R"([[1;1]])",
        R"([[2;2];[3;3];[4;4];[5;5];[6;6];[7;7];[8;8];[9;9]])",
        R"([[2;2];[3;3];[4;4];[5;5];[6;6];[7;7];[8;8]])",
        R"([[2;2];[3;3];[4;4];[5;5];[6;6];[7;7];[8;8]])",
        R"([[1;1]])",
        R"([[1;1]])",
        R"([[1;1];[3;3];[5;5];[7;7];[9;9]])",
        R"([[3;3];[5;5];[7;7];[9;9]])",
        R"([[8;8];[9;9]])",
    };

    std::vector<std::string> queries = {
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a == 1 and t1.b = 1 order by t1.a;
        )",
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > 1 order by t1.a;
        )",
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > 1 and t1.a < 9 order by t1.a;
        )",
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > 1 and t1.c < 9 order by t1.a;
        )",
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a = 1 and t1.c = 1 order by t1.a;
        )",
        // FIXME: This is a fullscan for t2 table, because we do not push t2.a = 1 and t2.b = 1
        R"(
            SELECT t1.a, t2.a FROM `/Root/t1` as t1 inner join `/Root/t2` as t2 on t1.a = t2.a WHERE t1.a = 1 and t2.b = 1 order by t1.a;
        )",
        // IN lists longer than 5 items are not expanded into an Or chain by peephole.
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a IN (1, 3, 5, 7, 9, 11) order by t1.a;
        )",
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a IN (1, 3, 5, 7, 9, 11) and t1.c > 1 order by t1.a;
        )",
        // IS NOT NULL over a non optional key column.
        R"(
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a IS NOT NULL and t1.a > 7 order by t1.a;
        )",
    };

    // A single range known at compile time is passed to a row table read as literal key bounds, so it is not
    // computed in a separate transaction. Other ranges, and the ranges of a column table read, are computed.
    auto checkRanges = [&](const TString& ast, const std::string& query, bool literal) {
        if (literal && !columnTables) {
            UNIT_ASSERT_C(ast.Contains("KqlKeyInc") || ast.Contains("KqlKeyExc"),
                          "Ranges not pushed as a literal range for query: " << query << ", ast:\n" << ast);
            UNIT_ASSERT_C(!ast.Contains("RangeFinalize") && !ast.Contains("kqp_physical_tx_param_binding"),
                          "Ranges computed for query: " << query << ", ast:\n" << ast);
        } else {
            UNIT_ASSERT_C(ast.Contains("RangeFinalize"), "Ranges not pushed for query: " << query << ", ast:\n" << ast);
        }
    };
    // IN lists are several ranges. The bound of IS NOT NULL and a literal bound cannot be compared at compile time,
    // so their intersection is not a literal range either.
    const std::vector<bool> literalRanges = {true, true, true, true, true, true, false, false, false};

    auto queryClient = kikimr.GetQueryClient();
    for (ui32 i = 0; i < queries.size(); ++i) {
        const auto &query = queries[i];
        auto session = queryClient.GetSession().GetValueSync().GetSession();
        auto result =
            session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        checkRanges(TString{*result.GetStats()->GetAst()}, query, literalRanges[i]);

        result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                     .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
    }

    const std::vector<std::vector<std::pair<std::string, ui64>>> paramsVector{
        {{"$param0", 1}, {"$param1", 1}}, {{"$param0", 1}, {"$param1", 9}}, {{"$param0", 1}, {"$param1", 9}}, {{"$param0", 1}, {"$param1", 1}}};

    queries = {
        R"(
            declare $param0 as Int64;
            declare $param1 as Int64;
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a == $param0 and t1.b = $param1 order by t1.a;
        )",
        R"(
            declare $param0 as Int64;
            declare $param1 as Int64;
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > $param0 and t1.a < $param1 order by t1.a;
        )",
        R"(
            declare $param0 as Int64;
            declare $param1 as Int64;
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > $param0 and t1.c < $param1 order by t1.a;
        )",
        R"(
            declare $param0 as Int64;
            declare $param1 as Int64;
            SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a = $param0 and t1.c = $param1 order by t1.a;
        )",
    };

    results = {
        R"([[1;1]])",
        R"([[2;2];[3;3];[4;4];[5;5];[6;6];[7;7];[8;8]])",
        R"([[2;2];[3;3];[4;4];[5;5];[6;6];[7;7];[8;8]])",
        R"([[1;1]])",
    };

    for (ui32 i = 0; i < queries.size(); ++i) {
        const auto& query = queries[i];
        auto session = queryClient.GetSession().GetValueSync().GetSession();
        auto result =
            session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        // The parameters have the key column type, so the bounds are the parameters themselves.
        checkRanges(TString{*result.GetStats()->GetAst()}, query, /*literal=*/true);

        auto params = paramsVector[i];
        // clang-format off
        auto qParams = TParamsBuilder()
            .AddParam(params[0].first)
                .Int64(params[0].second)
            .Build()
            .AddParam(params[1].first)
                .Int64(params[1].second)
            .Build()
        .Build();
        // clang-format on

        result =
            session
                .ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), qParams, NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
        //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
    }
}

void TestOlapProjectionPushdown(bool explain) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
    // Fallback is enabled to be able to insert values by `INSERT VALUES`.
    appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(!explain);
    appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
    appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

    TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
    auto tableClient = kikimr.GetTableClient();
    auto session = tableClient.CreateSession().GetValueSync().GetSession();

    auto queryClient = kikimr.GetQueryClient();
    auto result = queryClient.GetSession().GetValueSync();
    NStatusHelpers::ThrowOnError(result);
    auto session2 = result.GetSession();

    auto res = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/foo` (
            a Int64	NOT NULL,
            b Int32,
            timestamp Timestamp,
            jsonDoc JsonDocument,
            jsonDoc1 JsonDocument,
            primary key(a)
        )
        PARTITION BY HASH(a)
        WITH (STORE = COLUMN);
    )").GetValueSync();
    UNIT_ASSERT(res.IsSuccess());

    if (!explain) {
        auto insertRes = session2.ExecuteQuery(R"(
            INSERT INTO `/Root/foo` (a, b, timestamp, jsonDoc, jsonDoc1)
            VALUES (1, 1, Timestamp("1970-01-01T00:00:03.000001Z"), JsonDocument('{"a.b.c" : "a1", "b.c.d" : "b1", "c.d.e" : "c1"}'), JsonDocument('{"a" : "1.1", "b" : "1.2", "c" : "1.3"}'));
            INSERT INTO `/Root/foo` (a, b, timestamp, jsonDoc, jsonDoc1)
            VALUES (2, 11, Timestamp("1970-01-01T00:00:03.000001Z"), JsonDocument('{"a.b.c" : "a2", "b.c.d" : "b2", "c.d.e" : "c2"}'), JsonDocument('{"a" : "2.1", "b" : "2.2", "c" : "2.3"}'));
            INSERT INTO `/Root/foo` (a, b, timestamp, jsonDoc, jsonDoc1)
            VALUES (3, 11, Timestamp("1970-01-01T00:00:03.000001Z"), JsonDocument('{"b.c.a" : "a3", "b.c.d" : "b3", "c.d.e" : "c3"}'), JsonDocument('{"x" : "3.1", "y" : "1.2", "z" : "1.3"}'));
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(insertRes.IsSuccess());
    }

    std::vector<TString> queries = {
        R"(
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
            PRAGMA YqlSelect = 'force';

            SELECT a, JSON_VALUE(jsonDoc,"$.\"a.b.c\"") as result FROM `/Root/foo`
            where b > 10
            order by a;
        )",
        R"(
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
            PRAGMA YqlSelect = 'force';

            SELECT a, JSON_VALUE(jsonDoc, "$.\"a.b.c\"") as result, JSON_VALUE(jsonDoc1, "$.\"x\"") as result1 FROM `/Root/foo`
            where b > 10
            order by a;
        )",
        R"(
            PRAGMA kikimr.OptEnableOlapPushdownProjections="true";
            PRAGMA YqlSelect = 'force';

            SELECT a, JSON_VALUE(jsonDoc, "$.\"a.b.c\"") as result
            FROM `/Root/foo`
            WHERE timestamp = Timestamp("1970-01-01T00:00:03.000001Z")
            ORDER BY a
            LIMIT 1;
        )",
        R"(
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
            PRAGMA YqlSelect = 'force';

            SELECT a, (JSON_VALUE(jsonDoc, "$.\"a.b.c\"") in ["a1", "a3", "a4"]) as col1, CAST(JSON_VALUE(jsonDoc1, "$.\"a\"") as Double) as col2
            FROM `/Root/foo`
            ORDER BY a;
        )",
        R"(
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
            PRAGMA YqlSelect = 'force';

            SELECT a, JSON_VALUE(jsonDoc, "$.\"a.b.c\"") as result, JSON_VALUE(jsonDoc, "$.\"c.d.e\"") as result1 FROM `/Root/foo`
            where b > 10
            order by a;
        )",
        R"(
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
            PRAGMA YqlSelect = 'force';

            SELECT (JSON_VALUE(jsonDoc, "$.\"a.b.c\"") in ["a1", "a3", "a4"]) as col1,
                   CAST(JSON_VALUE(jsonDoc1, "$.\"a\"") as Double) as col2,
                   CAST(JSON_VALUE(jsonDoc1, "$.\"b\"") as Double) as col3
            FROM `/Root/foo`
            ORDER BY col2;
        )",
    };

    const std::vector<TString> results = {
         R"([[2;["a2"]];[3;#]])",
         R"([[2;["a2"];#];[3;#;["3.1"]]])",
         R"([[1;["a1"]]])",
         R"([[1;[%true];[1.1]];[2;[%false];[2.1]];[3;#;#]])",
         R"([[2;["a2"];["c2"]];[3;#;["c3"]]])",
         R"([[#;#;#];[[%true];[1.1];[1.2]];[[%false];[2.1];[2.2]]])"
    };

    for (ui32 i = 0; i < queries.size(); ++i) {
        const auto query = queries[i];

        if (explain) {
            auto result =
                session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("KqpOlapProjections") != std::string::npos, TStringBuilder() << "Projections not pushed down. Query: " << query);
            UNIT_ASSERT_C(ast.find("KqpOlapProjection") != std::string::npos, TStringBuilder() << "Projection not pushed down. Query: " << query);

            if (i == 0) {
                UNIT_ASSERT_C(result.GetStats()->GetPlan().has_value(), "Missing explain plan");
                const auto plan = TString{*result.GetStats()->GetPlan()};
                const auto simplifiedPlan = GetSimplifiedPlan(plan);
                const auto* readOp = FindOperatorByStringField(simplifiedPlan, "Table", "foo");
                UNIT_ASSERT_C(readOp, plan);
                UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "a"), plan);
                UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "b"), plan);
                UNIT_ASSERT_C(StringArrayFieldContains(*readOp, "ReadColumns", "jsonDoc"), plan);
                UNIT_ASSERT_C(!StringArrayFieldContains(*readOp, "ReadColumns", "timestamp"), plan);
                UNIT_ASSERT_C(!StringArrayFieldContains(*readOp, "ReadColumns", "jsonDoc1"), plan);
            }
        } else {
            auto result = session2.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            TString output = FormatResultSetYson(result.GetResultSet(0));
            //Cout << output << Endl;
            CompareYson(output, results[i]);
        }
    }
}

// The names of the operators in the plan stage that reads `table`, or nothing if no stage reads it.
TVector<TString> GetReadStageOperators(const NJson::TJsonValue& node, const TString& table) {
    if (node.IsArray()) {
        for (const auto& child : node.GetArraySafe()) {
            if (auto operators = GetReadStageOperators(child, table); !operators.empty()) {
                return operators;
            }
        }
        return {};
    }
    if (!node.IsMap()) {
        return {};
    }

    const auto& map = node.GetMapSafe();
    if (const auto operators = map.find("Operators"); operators != map.end() && operators->second.IsArray()) {
        TVector<TString> names;
        bool reads = false;
        for (const auto& op : operators->second.GetArraySafe()) {
            const auto& opMap = op.GetMapSafe();
            if (const auto name = opMap.find("Name"); name != opMap.end() && name->second.IsString()) {
                names.push_back(name->second.GetStringSafe());
            }
            if (const auto path = opMap.find("Path"); path != opMap.end() && path->second.IsString()) {
                reads |= path->second.GetStringSafe() == table;
            }
        }
        if (reads) {
            return names;
        }
    }
    for (const auto& [_, child] : map) {
        if (auto operators = GetReadStageOperators(child, table); !operators.empty()) {
            return operators;
        }
    }
    return {};
}

TKikimrSettings MakeSysViewSettings() {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    auto& config = *settings.AppConfig.MutableTableServiceConfig();
    config.SetEnableNewRBO(true);
    config.SetEnableFallbackOnRowTables(false);
    config.SetEnableFallbackOnDML(false);
    config.SetEnableFallbackOnMultipleStatements(false);
    config.SetEnableFallbackToYqlOptimizer(false);
    return settings;
}

TKikimrSettings MakeSharedReadSettings(bool channelSpilling) {
    TKikimrSettings settings;
    auto& config = *settings.AppConfig.MutableTableServiceConfig();
    config.SetEnableNewRBO(true);
    config.SetEnableFallbackOnRowTables(false);
    config.SetEnableFallbackToYqlOptimizer(false);
    config.SetDefaultCostBasedOptimizationLevel(0);
    config.SetEnableKqpScanQuerySourceRead(true);
    config.SetEnableQueryServiceSpilling(channelSpilling);
    NKikimrKqp::TKqpSetting spilling;
    spilling.SetName("_KqpEnableSpilling");
    spilling.SetValue("true");
    settings.SetKqpSettings({spilling});
    return settings;
}

TCollectedStreamResult RunSharedReadScan(NYdb::NTable::TTableClient& db, const TString& query, const TString& expected) {
    auto stream = db.StreamExecuteScanQuery(query,
        TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
    auto result = CollectStreamResult(stream);
    CompareYsonUnordered(expected, result.ResultSetYson, query);
    return result;
}

void CheckStorageReads(const Ydb::TableStats::QueryStats& stats, ui64 rows, ui64 bytes, const TString& query) {
    ui64 readRows = 0;
    ui64 readBytes = 0;
    for (const auto& phase : stats.query_phases()) {
        for (const auto& table : phase.table_access()) {
            readRows += table.reads().rows();
            readBytes += table.reads().bytes();
        }
    }
    UNIT_ASSERT_VALUES_EQUAL_C(readRows, rows, query);
    UNIT_ASSERT_VALUES_EQUAL_C(readBytes, bytes, query);
}

void CheckReadStage(const TString& json, const TString& table, const TString& name, size_t count) {
    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(json, &plan, true), json);
    const auto operators = GetReadStageOperators(plan.GetMapSafe().at("Plan"), table);
    UNIT_ASSERT_VALUES_EQUAL_C(std::count(operators.begin(), operators.end(), name), count, json);
}

} // namespace

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYqlTests;

Y_UNIT_TEST_SUITE(KqpRboYql) {

    Y_UNIT_TEST_TWIN(SharedRowReads, Spilling) {
        TKikimrRunner kikimr(MakeSharedReadSettings(Spilling));
        auto db = kikimr.GetTableClient();
        const auto before = GetNewRBOCompileCounters(kikimr);
        size_t queries = 0;

        const auto checkScan = [&](const TString& query, const TString& expected, ui64 rows, ui64 bytes) {
            ++queries;
            const auto result = RunSharedReadScan(db, query, expected);
            UNIT_ASSERT(result.QueryStats);
            CheckStorageReads(*result.QueryStats, rows, bytes, query);
            return result.PlanJson;
        };

        const auto checkQuery = [&](const TString& query, const TString& expected) {
            ++queries;
            auto result = kikimr.GetQueryClient().ExecuteQuery(query, NQuery::TTxControl::BeginTx().CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            return result;
        };

        // The old optimizer shares one Key scan across these branches when channel spilling is available.
        checkScan(R"(
            SELECT COUNT(*) FROM KeyValue AS l JOIN KeyValue AS r ON l.Key = r.Key;
        )", "[[2u]]", Spilling ? 2 : 4, Spilling ? 16 : 32);
        checkScan(R"(
            $keys = (SELECT l.Key AS Key FROM KeyValue AS l JOIN KeyValue AS r ON l.Key = r.Key GROUP BY l.Key);
            SELECT l.Key AS Key FROM $keys AS k JOIN KeyValue AS l ON l.Key = k.Key ORDER BY Key;
        )", "[[[1u]];[[2u]]]", Spilling ? 2 : 6, Spilling ? 16 : 48);
        checkScan("SELECT Key FROM KeyValue UNION ALL SELECT Key FROM KeyValue",
            "[[[1u]];[[2u]];[[1u]];[[2u]]]", Spilling ? 2 : 4, Spilling ? 16 : 32);
        checkScan("SELECT MIN(Key) AS k FROM KeyValue UNION ALL SELECT MAX(Key) AS k FROM KeyValue",
            "[[[1u]];[[2u]]]", Spilling ? 2 : 4, Spilling ? 16 : 32);
        checkScan(R"(
            $keys = (SELECT Key FROM KeyValue);
            SELECT Key FROM $keys UNION ALL SELECT Key FROM $keys UNION ALL SELECT Key FROM KeyValue;
        )", "[[[1u]];[[2u]];[[1u]];[[2u]];[[1u]];[[2u]]]", Spilling ? 2 : 6, Spilling ? 16 : 48);

        // The shared scan reads Value, Fk22 and Fk21 once. Each branch has its own predicate and output.
        const auto filtered = checkScan(R"(
            SELECT Value AS v FROM Join1 WHERE Fk21 = 101u
            UNION ALL
            SELECT Fk22 AS v FROM Join1 WHERE Fk21 = 102u;
        )", R"([[["Value1"]];[["Value1"]];[["Two"]]])", Spilling ? 9 : 18, Spilling ? 117 : 162);
        if (Spilling) {
            UNIT_ASSERT(filtered);
            CheckReadStage(*filtered, "/Root/Join1", "Filter", 2);
        }
        checkScan(R"(
            SELECT Key AS a, Value AS b FROM KeyValue
            UNION ALL SELECT Key + 20ul AS a, Value || "x" AS b FROM KeyValue;
        )", R"([[[1u];["One"]];[[2u];["Two"]];[[21u];["Onex"]];[[22u];["Twox"]]])", Spilling ? 2 : 4, Spilling ? 22 : 44);

        // Equal ranges can share. A different bound must still produce a separate read.
        checkScan("SELECT Key FROM KeyValue WHERE Key = 1u UNION ALL SELECT Key FROM KeyValue WHERE Key = 1u",
            "[[[1u]];[[1u]]]", Spilling ? 1 : 2, Spilling ? 8 : 16);
        checkScan("SELECT Key FROM KeyValue WHERE Key = 1u UNION ALL SELECT Key FROM KeyValue WHERE Key = 2u",
            "[[[1u]];[[2u]]]", 2, 16);
        // The range needs Key for its bounds, but the unrestricted scan only fetches Value.
        // Keep the reverse read separate so that it still fetches just one key.
        checkScan(R"(
            SELECT CAST(Key AS String) AS v FROM (SELECT Key FROM KeyValue WHERE Key >= 1u ORDER BY Key DESC LIMIT 1)
            UNION ALL SELECT Value AS v FROM KeyValue WHERE Key >= 1u;
        )", R"([[["2"]];[["One"]];[["Two"]]])", 3, 24);
        const auto top = checkScan(R"(
            SELECT * FROM (SELECT Key FROM KeyValue ORDER BY Key DESC LIMIT 1)
            UNION ALL SELECT Key FROM KeyValue;
        )", "[[[2u]];[[1u]];[[2u]]]", Spilling ? 2 : 3, Spilling ? 16 : 24);
        if (Spilling) {
            UNIT_ASSERT(top);
            CheckReadStage(*top, "/Root/KeyValue", "TopSort", 1);

            // Merge each output in its own order across both shards. Apply OFFSET once, after the merge.
            const auto ordered = checkScan(R"(
                SELECT * FROM (SELECT Key FROM Join1 ORDER BY Key DESC LIMIT 1 OFFSET 2)
                UNION ALL SELECT * FROM (SELECT Key FROM Join1 ORDER BY Key LIMIT 1)
                UNION ALL SELECT Key FROM Join1 WHERE Value = "Value1";
            )", "[[[7]];[[1]];[[1]];[[2]];[[9]]]", 9, 90);
            UNIT_ASSERT(ordered);
            CheckReadStage(*ordered, "/Root/Join1", "TopSort", 2);

            // Both named reads already have multiple consumers. Filter directly on the shared scan.
            const auto named = checkScan(R"(
                $keys = SELECT Key FROM KeyValue;
                $rows = SELECT Key, Value FROM KeyValue;
                SELECT Key FROM $keys UNION ALL SELECT Key FROM $keys
                UNION ALL SELECT Key FROM $rows WHERE Value = "One"
                UNION ALL SELECT Key FROM $rows WHERE Value = "Two";
            )", "[[[1u]];[[2u]];[[1u]];[[2u]];[[1u]];[[2u]]]", 2, 22);
            UNIT_ASSERT(named);
            CheckReadStage(*named, "/Root/KeyValue", "Filter", 2);

            // Query Service uses a stream lookup here. Only the filtered rows should supply keys.
            const auto lookup = checkQuery(R"(
                SELECT Value AS v FROM KeyValue
                UNION ALL SELECT r.Value AS v FROM KeyValue AS l JOIN KeyValue AS r ON l.Key = r.Key WHERE l.Value = "One";
            )", R"([[["One"]];[["Two"]];[["One"]]])");
            UNIT_ASSERT(lookup.GetStats() && lookup.GetStats()->GetAst() && lookup.GetStats()->GetPlan());
            UNIT_ASSERT_C(TString{*lookup.GetStats()->GetAst()}.Contains("KqpCnStreamLookup"), *lookup.GetStats()->GetAst());
            CheckReadStage(TString{*lookup.GetStats()->GetPlan()}, "/Root/KeyValue", "Filter", 1);
        }

        // A reverse read stops at key 2. Scanning the first branch to completion would fail on key 1.
        checkQuery(R"(
            SELECT * FROM (SELECT Unwrap(IF(Key = 2ul, Key)) AS k FROM KeyValue ORDER BY Key DESC LIMIT 1)
            UNION ALL SELECT Key AS k FROM KeyValue;
        )", "[[[2u]];[[1u]];[[2u]]]");
        checkQuery(R"(
            SELECT * FROM (SELECT Key FROM KeyValue WHERE Unwrap(IF(Key = 2ul, Key)) > 0ul ORDER BY Key DESC LIMIT 1)
            UNION ALL SELECT Key FROM KeyValue;
        )", "[[[2u]];[[1u]];[[2u]]]");

        // Two bounded branches keep their independent ordered reads.
        checkScan(R"(
            SELECT * FROM (SELECT Key FROM KeyValue ORDER BY Key LIMIT 1)
            UNION ALL SELECT * FROM (SELECT Key FROM KeyValue ORDER BY Key DESC LIMIT 1);
        )", "[[[1u]];[[2u]]]", 2, 16);

        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT(after.first >= before.first + queries);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST_TWIN(SharedColumnReads, Spilling) {
        TKikimrRunner kikimr(MakeSharedReadSettings(Spilling));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE ColumnKeys (Key Uint64 NOT NULL, Val Uint64 NOT NULL, PRIMARY KEY (Key))
            PARTITION BY HASH(Key) WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        NYdb::TValueBuilder rows;
        rows.BeginList().AddListItem().BeginStruct().AddMember("Key").Uint64(3).AddMember("Val").Uint64(4).EndStruct().EndList();
        const auto upsert = db.BulkUpsert("/Root/ColumnKeys", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        const auto before = GetNewRBOCompileCounters(kikimr);
        size_t queries = 0;
        const auto check = [&](const TString& query, const TString& expected, ui32 rowScans, ui32 columnScans) {
            ++queries;
            const auto result = RunSharedReadScan(db, query, expected);
            UNIT_ASSERT_C(result.PlanJson, query);
            NJson::TJsonValue plan;
            UNIT_ASSERT_C(NJson::ReadJsonTree(*result.PlanJson, &plan, true), *result.PlanJson);
            UNIT_ASSERT_VALUES_EQUAL_C(CountPlanNodesByKv(plan, "Path", "/Root/ColumnKeys"), columnScans, *result.PlanJson);
            UNIT_ASSERT_VALUES_EQUAL_C(CountPlanNodesByKv(plan, "Path", "/Root/KeyValue"), rowScans, *result.PlanJson);
            return result;
        };

        // The shared scan fetches both columns and keeps each branch's output bindings.
        check(R"(
            SELECT Key FROM ColumnKeys UNION ALL SELECT Val AS Key FROM ColumnKeys;
        )", "[[3u];[4u]]", 0, Spilling ? 1 : 2);
        check(R"(
            SELECT COALESCE(Key, 0ul) AS Key FROM KeyValue
            UNION ALL SELECT Key FROM ColumnKeys
            UNION ALL SELECT COALESCE(Key, 0ul) AS Key FROM KeyValue
            UNION ALL SELECT Key FROM ColumnKeys;
        )", "[[1u];[2u];[3u];[1u];[2u];[3u]]", Spilling ? 1 : 2, Spilling ? 1 : 2);

        // Even identical column shard filters must stay separate.
        const auto filtered = check(R"(
            PRAGMA Kikimr.OptEnableOlapPushdown = "true";
            SELECT Key FROM ColumnKeys WHERE Val = 4ul
            UNION ALL SELECT Key FROM ColumnKeys WHERE Val = 4ul;
        )", "[[3u];[3u]]", 0, 2);
        UNIT_ASSERT_C(filtered.Ast && filtered.Ast->Contains("KqpOlapFilter"), *filtered.PlanJson);

        // Only matching literal bounds can share, and only without a residual OLAP filter.
        check(R"(
            SELECT Val FROM ColumnKeys WHERE Key = 3ul
            UNION ALL SELECT Val FROM ColumnKeys WHERE Key = 3ul;
        )", "[[4u];[4u]]", 0, Spilling ? 1 : 2);
        check(R"(
            SELECT Val FROM ColumnKeys WHERE Key = 3ul
            UNION ALL SELECT Val FROM ColumnKeys WHERE Key = 5ul;
        )", "[[4u]]", 0, 2);
        const auto residual = check(R"(
            PRAGMA Kikimr.OptEnableOlapPushdown = "true";
            SELECT Val FROM ColumnKeys WHERE Key = 3ul
            UNION ALL SELECT Val FROM ColumnKeys WHERE Key = 3ul AND Val = 5ul;
        )", "[[4u]]", 0, 2);
        UNIT_ASSERT_C(residual.Ast && residual.Ast->Contains("KqpOlapFilter"), *residual.PlanJson);
        check(R"(
            SELECT Val FROM ColumnKeys WHERE Key IN (3ul, 5ul)
            UNION ALL SELECT Val FROM ColumnKeys WHERE Key IN (3ul, 5ul);
        )", "[[4u];[4u]]", 0, 2);

        // A named input can already have several consumers. Only one branch takes the top row.
        const auto named = check(R"(
            $keys = SELECT Key FROM ColumnKeys;
            SELECT * FROM (SELECT Key FROM $keys ORDER BY Key DESC LIMIT 1)
            UNION ALL SELECT Key FROM $keys;
        )", "[[3u];[3u]]", 0, Spilling ? 1 : 2);
        if (Spilling) {
            CheckReadStage(*named.PlanJson, "/Root/ColumnKeys", "TopSort", 1);
        }

        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT(after.first >= before.first + queries);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST(HideRowIdInStarProjection) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE docs (
                key Uint64 NOT NULL, value Utf8 NOT NULL, __ydb_row_id Uint64,
                PRIMARY KEY (key)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (ui64 key : {1, 2}) {
            rows.AddListItem().BeginStruct()
                .AddMember("key").Uint64(key)
                .AddMember("value").Utf8(ToString(key))
                .AddMember("__ydb_row_id").OptionalUint64(30 - 10 * key)
                .EndStruct();
        }
        const auto seed = db.BulkUpsert("/Root/docs", rows.EndList().Build()).GetValueSync();
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        const auto check = [&](const TString& query, const TVector<TString>& names, const TString& expected) {
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + 1, query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second, query);
            const auto resultSet = result.GetResultSet(0);
            const auto& columns = resultSet.GetColumnsMeta();
            UNIT_ASSERT_VALUES_EQUAL_C(columns.size(), names.size(), query);
            for (size_t i = 0; i < names.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(columns[i].Name, names[i], query);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(resultSet), expected, query);
        };
        check("SELECT * FROM docs ORDER BY __ydb_row_id;", {"key", "value"}, R"([[2u;"2"];[1u;"1"]])");
        check("SELECT d.* FROM docs AS d ORDER BY d.key;", {"key", "value"}, R"([[1u;"1"];[2u;"2"]])");
        // Both fields have the same type, so a positional mix-up can silently return the row ID.
        check("SELECT d.* FROM (SELECT Just(key) AS key, __ydb_row_id FROM docs) AS d ORDER BY d.key;",
            {"key"}, "[[[1u]];[[2u]]]");
        check("PRAGMA OrderedColumns; SELECT d.*, d.__ydb_row_id AS rid FROM docs AS d ORDER BY d.key;",
            {"key", "value", "rid"}, R"([[1u;"1";[20u]];[2u;"2";[10u]]])");
        check("SELECT * WITHOUT value FROM docs ORDER BY key;", {"key"}, "[[1u];[2u]]");
        check("PRAGMA OrderedColumns; SELECT d.*, d.__ydb_row_id AS rid WITHOUT d.value FROM docs AS d ORDER BY d.key;",
            {"key", "rid"}, "[[1u;[20u]];[2u;[10u]]]");
        check("PRAGMA OrderedColumns; SELECT d.__ydb_row_id AS rid, d.* WITHOUT d.value FROM docs AS d ORDER BY d.key;",
            {"rid", "key"}, "[[[20u];1u];[[10u];2u]]");
        check("SELECT __ydb_row_id WITHOUT value FROM docs ORDER BY key;", {"__ydb_row_id"}, "[[[20u]];[[10u]]]");
        check("SELECT * WITHOUT value FROM (SELECT * FROM docs) AS d ORDER BY key;", {"key"}, "[[1u];[2u]]");
        check("SELECT * FROM (SELECT key, __ydb_row_id FROM docs) AS d "
              "UNION ALL SELECT * WITHOUT value FROM docs ORDER BY key;", {"key"}, "[[1u];[1u];[2u];[2u]]");
        check("SELECT key, __ydb_row_id FROM docs ORDER BY key;", {"key", "__ydb_row_id"}, "[[1u;[20u]];[2u;[10u]]]");
        check("SELECT key AS __ydb_row_id FROM docs ORDER BY key;", {"__ydb_row_id"}, "[[1u];[2u]]");
        check("SELECT * FROM (SELECT 1 AS k, 2 AS __ydb_offset) AS d;", {"k"}, "[[1]]");
        check("SELECT * FROM (SELECT * FROM docs) AS d ORDER BY key;", {"key", "value"}, R"([[1u;"1"];[2u;"2"]])");
        check("$d = SELECT key, __ydb_row_id FROM docs; SELECT __ydb_row_id FROM $d ORDER BY key;",
            {"__ydb_row_id"}, "[[[20u]];[[10u]]]");
        // The second d names a separate table, so its row ID is still visible.
        check("SELECT d.key FROM (SELECT * FROM docs) AS d "
              "WHERE EXISTS (SELECT __ydb_row_id FROM docs AS d WHERE d.key = 1) ORDER BY d.key;",
            {"key"}, "[[1u];[2u]]");

        for (const auto& query : {
            "SELECT d.__ydb_row_id FROM (SELECT * FROM docs) AS d;",
            "SELECT d.__ydb_row_id FROM (SELECT * WITHOUT value FROM docs) AS d;",
            "SELECT * FROM (SELECT d.__ydb_row_id FROM (SELECT * FROM docs) AS d) AS s;",
            "SELECT EXISTS (SELECT d.__ydb_row_id FROM (SELECT * FROM docs) AS d);",
            "SELECT d.key FROM (SELECT * FROM docs) AS d "
            "WHERE EXISTS (SELECT e.key FROM docs AS e WHERE d.__ydb_row_id = e.__ydb_row_id);"
        }) {
            const auto hidden = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(hidden.GetStatus(), EStatus::GENERIC_ERROR, query << ": " << hidden.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(hidden.GetIssues().ToString(), "Member not found: __ydb_row_id");
        }
    }

    Y_UNIT_TEST(QualifiedStarBindsColumnsByName) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetDefaultCostBasedOptimizationLevel(0);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        // Same-typed fields in non-alphabetical order make a positional mix-up silent.
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE t (
                doc Uint64, id Uint64, line Uint64, flag Uint64,
                PRIMARY KEY (doc, id)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        const auto seed = session.ExecuteDataQuery(R"(
            UPSERT INTO t (doc, id, line, flag) VALUES (1ul, 3ul, 0ul, 7ul), (1ul, 2ul, 2ul, 8ul);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        for (const bool ordered : {false, true}) {
            const TString pragma = ordered ? "PRAGMA OrderedColumns; " : "";
            for (const auto* sql : {
                "SELECT t.* FROM t WHERE doc = 1 AND id = 3;",
                "SELECT t.* FROM t WHERE doc = 1 ORDER BY line LIMIT 1;",
            }) {
                const auto query = pragma + sql;
                const auto before = GetNewRBOCompileCounters(kikimr);
                const auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
                const auto after = GetNewRBOCompileCounters(kikimr);
                UNIT_ASSERT_VALUES_EQUAL_C(after.first, before.first + 1, query);
                UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second, query);

                auto row = result.GetResultSetParser(0);
                UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnsCount(), 4, query);
                UNIT_ASSERT_VALUES_EQUAL_C(row.RowsCount(), 1, query);
                UNIT_ASSERT_C(row.TryNextRow(), query);
                UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnParser("doc").GetOptionalUint64().value(), 1, query);
                UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnParser("id").GetOptionalUint64().value(), 3, query);
                UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnParser("line").GetOptionalUint64().value(), 0, query);
                UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnParser("flag").GetOptionalUint64().value(), 7, query);
                if (ordered) {
                    UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnIndex("doc"), 0, query);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnIndex("id"), 1, query);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnIndex("line"), 2, query);
                    UNIT_ASSERT_VALUES_EQUAL_C(row.ColumnIndex("flag"), 3, query);
                }
            }
        }
    }

    Y_UNIT_TEST(TopSortPushedToRowRead) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeRes = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Uint64,
                b String,
                PRIMARY KEY (a)
            ) WITH (PARTITION_AT_KEYS = (2, 4));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeRes.IsSuccess(), schemeRes.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (ui64 i = 0; i < 5; ++i) {
            rows.AddListItem()
                .BeginStruct()
                .AddMember("a").Uint64(i)
                .AddMember("b").String(TStringBuilder() << "v" << i)
                .EndStruct();
        }
        rows.EndList();
        auto upsertRes = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsertRes.IsSuccess(), upsertRes.GetIssues().ToString());

        auto explainAst = [&](const TString& query) -> TString {
            auto result = session.ExplainDataQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            return TString(result.GetAst());
        };

        // ORDER BY a (PK) LIMIT 3: the read returns its rows in the key order ("Sorted"), and the
        // merge connection out of its stage keeps the order, so there is no sort.
        {
            auto ast = explainAst("SELECT a FROM `/Root/t1` ORDER BY a LIMIT 3;");
            UNIT_ASSERT_C(ast.Contains("'\"Sorted\""),
                "Expected the \"Sorted\" pushdown into the read settings, AST: " << ast);
            UNIT_ASSERT_C(!ast.Contains("WideTopSort"), "The sorted row read needs no sort, AST: " << ast);
            UNIT_ASSERT_C(ast.Contains("DqCnMerge"), "Expected a merge connection out of the read stage, AST: " << ast);
        }

        // ORDER BY a DESC (PK) LIMIT 3: as in the old optimizer, the read returns its rows in the reverse
        // key order ("Reverse"), so there is no sort either.
        {
            auto ast = explainAst("SELECT a FROM `/Root/t1` ORDER BY a DESC LIMIT 3;");
            UNIT_ASSERT_C(ast.Contains("'\"Sorted\"") && ast.Contains("'\"Reverse\""),
                "Expected a read in the reverse key order, AST: " << ast);
            UNIT_ASSERT_C(!ast.Contains("WideTopSort"), "The reverse row read needs no sort, AST: " << ast);
            UNIT_ASSERT_C(ast.Contains("DqCnMerge"), "Expected a merge connection out of the read stage, AST: " << ast);
        }

        // The last shard has one row. OFFSET can skip it and continue on the previous shard.
        {
            const TString query = R"(
                DECLARE $n AS Uint64;
                DECLARE $skip AS Uint64;
                SELECT a FROM `/Root/t1` ORDER BY a DESC LIMIT $n OFFSET $skip;
            )";
            const auto ast = explainAst(query);
            UNIT_ASSERT_C(ast.Contains("'\"Reverse\"") && ast.Contains("'\"ItemsLimit\""), ast);
            auto check = [&](ui64 n, ui64 skip, const TString& expected, ui64 reads) {
                auto params = db.GetParamsBuilder()
                    .AddParam("$n").Uint64(n).Build()
                    .AddParam("$skip").Uint64(skip).Build()
                    .Build();
                auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), params,
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
                AssertTableReads(result, "/Root/t1", reads);
            };
            check(2, 1, "[[[3u]];[[2u]]]", 3);
            check(1, 0, "[[[4u]]]", 1);
            check(Max<ui64>(), 2, "[[[2u]];[[1u]];[[0u]]]", 5);
        }

        // A residual predicate can reject the first rows, so it must run before the limit.
        {
            auto ast = explainAst("DECLARE $n AS Uint64; SELECT a FROM `/Root/t1` WHERE b != 'v0' ORDER BY a LIMIT $n;");
            UNIT_ASSERT_C(ast.Contains("'\"Sorted\"") && !ast.Contains("'\"ItemsLimit\""), ast);
        }

        // Negative control: ORDER BY b (non-PK) LIMIT 3 -> no pushdown, WideTopSort stays,
        // the read settings must not carry "Sorted".
        {
            auto ast = explainAst("SELECT a FROM `/Root/t1` ORDER BY b LIMIT 3;");
            UNIT_ASSERT_C(!ast.Contains("'\"Sorted\""),
                "no pushdown for ORDER BY non-PK; read must not carry \"Sorted\", AST: " << ast);
            UNIT_ASSERT_C(ast.Contains("WideTopSort"),
                "WideTopSort must stay for ORDER BY non-PK LIMIT, AST: " << ast);
        }
    }

    Y_UNIT_TEST_TWIN(RangePushdown, ColumnStore) {
        TestRangePushdown(ColumnStore);
    }

    Y_UNIT_TEST(RowRangeReadColumns) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE t (
                doc Int64 NOT NULL, id Int64 NOT NULL, line Int64 NOT NULL, flag Int64 NOT NULL,
                PRIMARY KEY (doc, id)
            ) WITH (PARTITION_AT_KEYS = (2));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [doc, id, line, flag] : TVector<std::tuple<i64, i64, i64, i64>>{
                 {1, 1, 20, 0}, {1, 2, 10, 1}, {2, 1, 30, 1}}) {
            rows.AddListItem().BeginStruct()
                .AddMember("doc").Int64(doc)
                .AddMember("id").Int64(id)
                .AddMember("line").Int64(line)
                .AddMember("flag").Int64(flag)
            .EndStruct();
        }
        const auto seed = db.BulkUpsert("/Root/t", rows.EndList().Build()).GetValueSync();
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());
        const auto index = session.ExecuteSchemeQuery("ALTER TABLE t ADD INDEX by_line GLOBAL ON (doc, line)").GetValueSync();
        UNIT_ASSERT_C(index.IsSuccess(), index.GetIssues().ToString());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto check = [&](const TString& sql, const TString& expected, std::optional<ui64> expectedBytes = {}) {
            const TString query = "PRAGMA ydb.CostBasedOptimizationLevel = '0'; " + sql;
            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Basic)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, query);
            if (expectedBytes) {
                ui64 bytes = 0;
                UNIT_ASSERT(result.GetStats());
                for (const auto& phase : result.GetStats()->GetQueryPhases()) {
                    for (const auto& table : phase.GetTableAccess()) {
                        bytes += table.GetReads().GetBytes();
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL_C(bytes, *expectedBytes, query);
            }
        };

        // Each stored Int64 adds eight bytes per row. Both sources need only line.
        check("SELECT line FROM t VIEW PRIMARY KEY WHERE doc = 1 ORDER BY line", "[[10];[20]]", 16);
        check("SELECT line FROM t VIEW by_line WHERE doc = 1 ORDER BY line", "[[10];[20]]", 16);
        check("SELECT line FROM t VIEW PRIMARY KEY WHERE doc IN (1, 2) ORDER BY line", "[[10];[20];[30]]", 24);
        // A residual filter still needs its inputs, even when one of them also bounds the range.
        check("SELECT line FROM t VIEW PRIMARY KEY WHERE doc = 1 AND flag = 1", "[[10]]", 32);
        check("SELECT line FROM t VIEW PRIMARY KEY WHERE doc >= 1 AND doc + flag = 2", "[[10]]", 72);
        // The index must still supply both primary key columns for the lookup of flag.
        check("SELECT flag FROM t VIEW by_line WHERE doc = 1 AND line = 10", "[[1]]", 24);
        // Keep keys used by the projection and by the merge across shards, and count rows with no live columns.
        check("SELECT doc FROM t VIEW PRIMARY KEY WHERE doc = 1", "[[1];[1]]", 16);
        check("SELECT line FROM t VIEW PRIMARY KEY WHERE doc >= 1 ORDER BY doc, id", "[[20];[10];[30]]");
        check("SELECT COUNT(*) FROM t VIEW PRIMARY KEY WHERE doc = 1", "[[2u]]");

        const auto plan = ExecuteExplain(querySession, "SELECT line FROM t VIEW PRIMARY KEY WHERE doc = 1 AND flag = 1");
        const auto simplified = GetSimplifiedPlan(plan);
        const auto* read = FindOperatorByStringField(simplified, "Name", "TableRangeScan");
        UNIT_ASSERT_C(read, plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*read, "ReadRangesKeys", "doc"), plan);
        UNIT_ASSERT_C(!StringArrayFieldContains(*read, "ReadColumns", "doc"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*read, "ReadColumns", "line"), plan);
        UNIT_ASSERT_C(StringArrayFieldContains(*read, "ReadColumns", "flag"), plan);
        UNIT_ASSERT_VALUES_EQUAL_C((*read)["Columns"].GetArraySafe().size(), 2, plan);
    }

    Y_UNIT_TEST(LiteralRanges) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Int64 NOT NULL,
                s String NOT NULL,
                v Int64,
                PRIMARY KEY (a, s)
            );

            CREATE TABLE `/Root/t2` (
                k Int64,
                v Int64,
                PRIMARY KEY (k)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, s, v] : TVector<std::tuple<i64, TString, i64>>{
                     {1, "a", 10}, {1, "b", 20}, {2, "a", 20}, {3, "c", 30}, {4, "d", 40}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").Int64(a)
                    .AddMember("s").String(s)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [k, v] : TVector<std::pair<std::optional<i64>, i64>>{{std::nullopt, 100}, {1, 101}, {2, 102}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("k").OptionalInt64(k)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t2", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // BulkUpsert does not support tables with sync indexes, so the index is built after loading.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_v GLOBAL ON (v);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            // A literal range is passed to the read as is; otherwise the ranges are computed in a separate transaction.
            bool Literal;
            TString Result;
            std::optional<i64> Param;
            TString ReadTable;
        };

        const TVector<TCase> cases = {
            // The Int32 literal is converted to the Int64 key type at compile time.
            {"SELECT a, s FROM `/Root/t1` WHERE a = 1 AND s = \"b\" ORDER BY a, s;", true, R"([[1;"b"]])", {}, "/Root/t1"},
            // The Utf8 literal is converted to the String key type at compile time.
            {"SELECT a, s FROM `/Root/t1` WHERE a = 1 AND s = \"b\"u ORDER BY a, s;", true, R"([[1;"b"]])", {}, "/Root/t1"},
            {"SELECT a, s FROM `/Root/t1` WHERE a = 2 ORDER BY a, s;", true, R"([[2;"a"]])", {}, "/Root/t1"},
            {"SELECT a, s FROM `/Root/t1` WHERE a > 1 AND a <= 3 ORDER BY a, s;", true, R"([[2;"a"];[3;"c"]])", {}, "/Root/t1"},
            {"SELECT a, s FROM `/Root/t1` WHERE a >= 3 ORDER BY a, s;", true, R"([[3;"c"];[4;"d"]])", {}, "/Root/t1"},
            // The read is redirected to the covering index, whose key starts with v.
            {"SELECT a, s FROM `/Root/t1` WHERE v = 20 ORDER BY a, s;", true, R"([[1;"b"];[2;"a"]])", {}, "/Root/t1/idx_v/indexImplTable"},
            {"SELECT k, v FROM `/Root/t2` WHERE k IS NULL;", true, R"([[#;[100]]])", {}, "/Root/t2"},
            {"DECLARE $p AS Int64; SELECT a, s FROM `/Root/t1` WHERE a = $p ORDER BY a, s;", true, R"([[3;"c"]])", 3, "/Root/t1"},
            // The parameter has to be converted to the key type, which needs computing.
            {"DECLARE $p AS Int32; SELECT a, s FROM `/Root/t1` WHERE a = $p ORDER BY a, s;", false, R"([[3;"c"]])", 3, "/Root/t1"},
            // Several ranges are not a single literal range.
            {"SELECT a, s FROM `/Root/t1` WHERE a IN (1, 3) ORDER BY a, s;", false, R"([[1;"a"];[1;"b"];[3;"c"]])", {}, "/Root/t1"},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            NYdb::TParamsBuilder paramsBuilder;
            if (testCase.Param) {
                if (testCase.Query.Contains("AS Int32")) {
                    paramsBuilder.AddParam("$p").Int32(*testCase.Param).Build();
                } else {
                    paramsBuilder.AddParam("$p").Int64(*testCase.Param).Build();
                }
            }
            const auto params = paramsBuilder.Build();

            auto explained = querySession.ExecuteQuery(testCase.Query, NYdb::NQuery::TTxControl::NoTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), testCase.Query << ": " << explained.GetIssues().ToString());
            const TString ast{*explained.GetStats()->GetAst()};
            Cerr << "EXAMPLE-AST-BEGIN " << testCase.Query << "\n" << ast << "\nEXAMPLE-AST-END" << Endl;  // TEMPORARY

            UNIT_ASSERT_C(ast.Contains(TStringBuilder() << "'\"" << testCase.ReadTable << "\""),
                          testCase.Query << ": expected a read of " << testCase.ReadTable << ", ast:\n" << ast);
            size_t transactions = 0;
            for (size_t pos = ast.find("(KqpPhysicalTx "); pos != TString::npos; pos = ast.find("(KqpPhysicalTx ", pos + 1)) {
                ++transactions;
            }
            const auto sourceBegin = ast.find("(KqpRowsSourceSettings ");
            UNIT_ASSERT_C(sourceBegin != TString::npos, testCase.Query << ": expected a read source, ast:\n" << ast);
            const TString source = ast.substr(sourceBegin, ast.find('\n', sourceBegin) - sourceBegin);
            const bool literalBounds = ast.Contains("KqlKeyInc") || ast.Contains("KqlKeyExc");
            if (testCase.Literal) {
                // The read source takes the bounds as is: no ranges are computed and there is no separate transaction.
                UNIT_ASSERT_C(literalBounds, testCase.Query << ": expected a literal range, ast:\n" << ast);
                UNIT_ASSERT_C(!source.Contains("kqp_physical_tx_param_binding"), testCase.Query << ": expected literal bounds in " << source);
                UNIT_ASSERT_C(!ast.Contains("RangeFinalize") && !ast.Contains("'\"compute\""),
                              testCase.Query << ": expected no computed ranges, ast:\n" << ast);
                UNIT_ASSERT_VALUES_EQUAL_C(transactions, 1, testCase.Query << ", ast:\n" << ast);
            } else {
                // A compute transaction runs the ranges program and passes its result to the read as a parameter.
                UNIT_ASSERT_C(!literalBounds, testCase.Query << ": expected no literal range, ast:\n" << ast);
                UNIT_ASSERT_C(ast.Contains("RangeFinalize") && ast.Contains("DqCnValue") && ast.Contains("'\"compute\""),
                              testCase.Query << ": expected ranges computed by a compute transaction, ast:\n" << ast);
                UNIT_ASSERT_C(source.Contains("%kqp_physical_tx_param_binding_"), testCase.Query << ": expected the computed ranges in " << source);
                UNIT_ASSERT_VALUES_EQUAL_C(transactions, 2, testCase.Query << ", ast:\n" << ast);
            }

            auto result = querySession.ExecuteQuery(testCase.Query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params)
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), testCase.Query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), testCase.Result, testCase.Query);
        }
    }

    // The bounds of a literal range can be parameters of the key column types. The read source takes the parameters
    // as is and the executer reads their values when the query runs, so one plan serves any values and needs no
    // separate transaction to compute the ranges.
    Y_UNIT_TEST(LiteralRangeWithParameters) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Int64 NOT NULL,
                s String NOT NULL,
                v Int64,
                PRIMARY KEY (a, s)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, s, v] : TVector<std::tuple<i64, TString, i64>>{
                     {1, "a", 10}, {1, "b", 20}, {2, "a", 20}, {3, "c", 30}, {4, "d", 40}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").Int64(a)
                    .AddMember("s").String(s)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto checkLiteralRange = [&](const TString& query, const TVector<TString>& bounds) {
            auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), query << ": " << explained.GetIssues().ToString());
            const TString ast{*explained.GetStats()->GetAst()};

            // The physical AST binds parameters to generated variables. Resolve their
            // names instead of depending on the printer's variable numbering.
            THashMap<TString, TString> parameterAliases;
            TStringBuf rest = ast;
            for (TStringBuf line; rest.NextTok('\n', line);) {
                if (!line.StartsWith("(let $") || !line.EndsWith(")")) {
                    continue;
                }
                const size_t nameEnd = line.find(' ', 5);
                const TStringBuf value = line.substr(nameEnd + 1, line.size() - nameEnd - 2);
                if (value.StartsWith("$") && value.find(' ') == TStringBuf::npos) {
                    parameterAliases[TString(value)] = TString(line.substr(5, nameEnd - 5));
                }
            }
            for (const auto& bound : bounds) {
                TString expectedBound;
                TStringBuf remaining = bound;
                for (TStringBuf token; remaining.NextTok(' ', token);) {
                    if (!expectedBound.empty()) {
                        expectedBound += ' ';
                    }
                    const bool closesBound = token.EndsWith(")");
                    const TString parameter(closesBound ? token.substr(0, token.size() - 1) : token);
                    const auto alias = parameterAliases.find(parameter);
                    expectedBound += alias == parameterAliases.end() ? parameter : alias->second;
                    if (closesBound) {
                        expectedBound += ')';
                    }
                }
                UNIT_ASSERT_C(ast.Contains(expectedBound), query << ": expected the bound " << expectedBound << ", ast:\n" << ast);
            }
            UNIT_ASSERT_C(!ast.Contains("RangeFinalize") && !ast.Contains("kqp_physical_tx_param_binding") && !ast.Contains("'\"compute\""),
                          query << ": expected no computed ranges, ast:\n" << ast);
            size_t transactions = 0;
            for (size_t pos = ast.find("(KqpPhysicalTx "); pos != TString::npos; pos = ast.find("(KqpPhysicalTx ", pos + 1)) {
                ++transactions;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(transactions, 1, query << ", ast:\n" << ast);
        };

        // A point on the whole key.
        const TString pointQuery = R"(
            DECLARE $a AS Int64;
            DECLARE $s AS String;
            SELECT a, s, v FROM `/Root/t1` WHERE a = $a AND s = $s;
        )";
        checkLiteralRange(pointQuery, {"(KqlKeyInc $a $s)"});
        for (const auto& [a, s, expected] : TVector<std::tuple<i64, TString, TString>>{
                 {1, "b", R"([[1;"b";[20]]])"}, {3, "c", R"([[3;"c";[30]]])"}, {3, "x", "[]"}, {9, "a", "[]"}}) {
            const auto params = NYdb::TParamsBuilder().AddParam("$a").Int64(a).Build().AddParam("$s").String(s).Build().Build();
            auto result = querySession.ExecuteQuery(pointQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params)
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, "a = " << a << ", s = " << s);
        }

        // A range between two parameters. The bounds are only known when the query runs, so the range can be empty.
        const TString rangeQuery = R"(
            DECLARE $lo AS Int64;
            DECLARE $hi AS Int64;
            SELECT a, s FROM `/Root/t1` WHERE a >= $lo AND a < $hi ORDER BY a, s;
        )";
        checkLiteralRange(rangeQuery, {"(KqlKeyInc $lo)", "(KqlKeyExc $hi)"});
        for (const auto& [lo, hi, expected] : TVector<std::tuple<i64, i64, TString>>{
                 {1, 3, R"([[1;"a"];[1;"b"];[2;"a"]])"}, {3, 10, R"([[3;"c"];[4;"d"]])"}, {2, 2, "[]"}, {4, 1, "[]"}}) {
            const auto params = NYdb::TParamsBuilder().AddParam("$lo").Int64(lo).Build().AddParam("$hi").Int64(hi).Build().Build();
            auto result = querySession.ExecuteQuery(rangeQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params)
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, "lo = " << lo << ", hi = " << hi);
        }
    }

    Y_UNIT_TEST(RangePushdownExplain) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto dbSession = db.CreateSession().GetValueSync().GetSession();

        TString schemaQ = R"(
            CREATE TABLE `/Root/t1` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                primary key(a, b)
            ) WITH (STORE = column);
        )";

        auto schemaResult = dbSession.ExecuteSchemeQuery(schemaQ).GetValueSync();
        UNIT_ASSERT_C(schemaResult.IsSuccess(), schemaResult.GetIssues().ToString());

        {
            auto db = kikimr.GetQueryClient();
            auto res = db.GetSession().GetValueSync();
            NStatusHelpers::ThrowOnError(res);
            auto session = res.GetSession();

            auto result =
                session.ExecuteQuery(
                    R"(
                        SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.a > 1 and t1.a < 9 order by t1.a;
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

    Y_UNIT_TEST(Indexes_newRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(0);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(false);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        // appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Table` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const std::vector<std::tuple<i32, i32, TString, TString>> data = {
            {0, 0, "0", "1"}, {0, 0, "1", "2"}, {0, 1, "0", "3"}, {0, 1, "1", "4"},
            {1, 0, "0", "5"}, {1, 0, "1", "6"}, {1, 1, "0", "7"}, {1, 1, "1", "8"},
        };

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [key, subKey1, subKey2, value] : data) {
            rows.AddListItem()
                .BeginStruct()
                .AddMember("Key").OptionalInt32(key)
                .AddMember("SubKey1").OptionalInt32(subKey1)
                .AddMember("SubKey2").OptionalString(subKey2)
                .AddMember("Value1").OptionalString(value)
                .AddMember("Value2").OptionalString(value)
                .EndStruct();
        }
        rows.EndList();
        auto upsertResult = db.BulkUpsert("/Root/Table", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());

        for (const auto& addIndex : {
                 "ALTER TABLE `/Root/Table` ADD INDEX Index12 GLOBAL ON (SubKey1, SubKey2);",
                 "ALTER TABLE `/Root/Table` ADD INDEX Index21 GLOBAL ON (SubKey2, Value1);",
                 "ALTER TABLE `/Root/Table` ADD INDEX Index212 GLOBAL ON (SubKey2) COVER (Value2);",
             }) {
            result = session.ExecuteSchemeQuery(addIndex).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        db = kikimr.GetTableClient();
        session = db.CreateSession().GetValueSync().GetSession();
        auto db2 = kikimr.GetQueryClient();
        auto session2 = db2.GetSession().GetValueSync().GetSession();

        std::vector<std::string> queries = {
            // R"(
            //     -- принудительно выбирается индекс с помощью конструкции VIEW, sort is free
            //     SELECT t.SubKey1
            //     FROM `/Root/Table` VIEW `Index12` as t
            //     WHERE t.SubKey2 = "0"
            //     order by t.SubKey1;
            // )",
            R"(
                -- выбирается индекс Index12 (not PK), point prefix для него 1, thus re-sort is expected
                SELECT *
                FROM `/Root/Table`
                WHERE SubKey1 = 1 and SubKey2 > "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- не выбирается никакой индекс, так как PK основной таблицы имеет самый длинный point prefix, sort is free
                SELECT * 
                FROM Table `/Root/Table`
                WHERE Key = 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212 (not PK or Index21), since Index212 has order SubKey2 and Key, thus re-sort is expected
                SELECT * 
                FROM Table `/Root/Table`
                WHERE Key = 0 and SubKey2 = "1"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- должен использоваться Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE Key >= 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE SubKey1 > 0
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index21 (not Index212), both tie on score, Index21 is lexicographically first, thus re-sort is expected
                SELECT *
                FROM Table
                WHERE SubKey2 = "1"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212, still re-order is expected
                SELECT Value2
                FROM Table
                WHERE SubKey2 = "0"
                ORDER BY Value2;
            )",
            R"(
                -- используется Index12, thus re-sort is expected
                SELECT * 
                FROM Table 
                WHERE SubKey1 = 0
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212 (not Index21), since the sort is free due to key order of covering Index212
                SELECT Key, SubKey1, SubKey2
                FROM Table
                WHERE SubKey2 = "1"
                ORDER BY SubKey2, Key, SubKey1
                LIMIT 2;
            )",
        };

        std::vector<std::string> results = {
            // R"([[[0]];[[0]];[[1]];[[1]]])",
            R"([[[0];[1];["1"];["4"];["4"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[[0];[0];["0"];["1"];["1"]]])",
            R"([[[0];[0];["1"];["2"];["2"]];[[0];[1];["1"];["4"];["4"]]])",
            R"([[[0];[0];["0"];["1"];["1"]];[[1];[0];["0"];["5"];["5"]]])",
            R"([[[0];[1];["0"];["3"];["3"]];[[0];[1];["1"];["4"];["4"]];[[1];[1];["0"];["7"];["7"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[[0];[0];["1"];["2"];["2"]];[[0];[1];["1"];["4"];["4"]];[[1];[0];["1"];["6"];["6"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[["1"]];[["3"]];[["5"]];[["7"]]])",
            R"([[[0];[0];["0"];["1"];["1"]];[[0];[0];["1"];["2"];["2"]];[[1];[0];["0"];["5"];["5"]];[[1];[0];["1"];["6"];["6"]]])",
            R"([[[0];[0];["1"]];[[0];[1];["1"]]])",
        };

        std::vector<TString> expectedIndexes = {
            // "Index12",
            "Index12",
            "", // PK
            "Index212",
            "Index12",
            "Index12",
            "Index21",
            "Index212",
            "Index12",
            "Index212",
        };

        const std::string header = "PRAGMA ydb.OptDisableAutoIndexSelection = \"false\";\n";
        for (ui32 i = 0; i < queries.size(); ++i) {
            const std::string query = header + queries[i];
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
            Cout << query << "\n";
            auto result2 = session2.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
            const auto plan = TString{*result2.GetStats()->GetPlan()};
            PrintPlan(plan, /*analyzeMode=*/false);
            const auto ast = TString{*result2.GetStats()->GetAst()};
            Cout << "Plan AST:\n" << ast;

            const auto& expectedIndex = expectedIndexes[i];
            if (expectedIndex.empty()) {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), "query #" << i << " must read the main table, ast:\n" << ast);
                UNIT_ASSERT_C(!plan.Contains("indexImplTable"), "query #" << i << " must read the main table, plan:\n" << plan);
            } else {
                const auto implTable = TString::Join(expectedIndex, "/indexImplTable");
                UNIT_ASSERT_C(ast.Contains(implTable), "query #" << i << " expected index " << expectedIndex << ", ast:\n" << ast);
                UNIT_ASSERT_C(plan.Contains(expectedIndex) && plan.Contains("indexImplTable"), "query #" << i << " expected index " << expectedIndex << ", plan:\n" << plan);
            }
        }
    }

    Y_UNIT_TEST(Indexes_oldRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        // appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(0);
        // appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(false);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Table` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2),
                INDEX Index12 GLOBAL ON (SubKey1, SubKey2),
                INDEX Index21 GLOBAL ON (SubKey2, Value1),
                INDEX Index212 GLOBAL ON (SubKey2) COVER (Value2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        result = session.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/Table` (Key, SubKey1, SubKey2, Value1, Value2) VALUES
                (0, 0, "0", "1", "1"),
                (0, 0, "1", "2", "2"),
                (0, 1, "0", "3", "3"),
                (0, 1, "1", "4", "4"),
                (1, 0, "0", "5", "5"),
                (1, 0, "1", "6", "6"),
                (1, 1, "0", "7", "7"),
                (1, 1, "1", "8", "8");
        )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        db = kikimr.GetTableClient();
        session = db.CreateSession().GetValueSync().GetSession();
        auto db2 = kikimr.GetQueryClient();
        auto session2 = db2.GetSession().GetValueSync().GetSession();

        std::vector<std::string> queries = {
            R"(
                -- принудительно выбирается индекс с помощью конструкции VIEW, sort is free
                SELECT t.SubKey1
                FROM `/Root/Table` VIEW `Index12` as t
                WHERE t.SubKey2 = "0"
                order by t.SubKey1;
            )",
            R"(
                -- выбирается индекс Index12 (not PK), point prefix для него 1, thus re-sort is expected
                SELECT *
                FROM `/Root/Table`
                WHERE SubKey1 = 1 and SubKey2 > "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- не выбирается никакой индекс, так как PK основной таблицы имеет самый длинный point prefix, sort is free
                SELECT * 
                FROM Table `/Root/Table`
                WHERE Key = 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212 (not PK or Index21), since Index212 has order SubKey2 and Key, thus re-sort is expected
                SELECT * 
                FROM Table `/Root/Table`
                WHERE Key = 0 and SubKey2 = "1"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- должен использоваться Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE Key >= 0 and SubKey1 = 0 And SubKey2 = "0"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index12, sort is free
                SELECT * 
                FROM Table 
                WHERE SubKey1 > 0
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index21 (not Index212), since Index21 is declared first, thus re-sort is expected
                SELECT * 
                FROM Table 
                WHERE SubKey2 = "1"
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212, still re-order is expected
                SELECT Value2 
                FROM Table 
                WHERE SubKey2 = "0"
                ORDER BY Value2;
            )",
            R"(
                -- используется Index12, thus re-sort is expected
                SELECT * 
                FROM Table 
                WHERE SubKey1 = 0
                ORDER BY Key, SubKey1, SubKey2;
            )",
            R"(
                -- используется Index212 (not Index21), since the sort is free due to key order of covering Index212
                SELECT Key, SubKey1, SubKey2
                FROM Table
                WHERE SubKey2 = "1"
                ORDER BY SubKey2, Key, SubKey1
                LIMIT 2;
            )",
        };

        std::vector<std::string> results = {
            R"([[[0]];[[0]];[[1]];[[1]]])",
            R"([[[0];[1];["1"];["4"];["4"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[[0];[0];["0"];["1"];["1"]]])",
            R"([[[0];[0];["1"];["2"];["2"]];[[0];[1];["1"];["4"];["4"]]])",
            R"([[[0];[0];["0"];["1"];["1"]];[[1];[0];["0"];["5"];["5"]]])",
            R"([[[0];[1];["0"];["3"];["3"]];[[0];[1];["1"];["4"];["4"]];[[1];[1];["0"];["7"];["7"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[[0];[0];["1"];["2"];["2"]];[[0];[1];["1"];["4"];["4"]];[[1];[0];["1"];["6"];["6"]];[[1];[1];["1"];["8"];["8"]]])",
            R"([[["1"]];[["3"]];[["5"]];[["7"]]])",
            R"([[[0];[0];["0"];["1"];["1"]];[[0];[0];["1"];["2"];["2"]];[[1];[0];["0"];["5"];["5"]];[[1];[0];["1"];["6"];["6"]]])",
            R"([[[0];[0];["1"]];[[0];[1];["1"]]])",
        };

        std::vector<TString> expectedIndexes = {
            "Index12",
            "Index12",
            "", // PK
            "Index212",
            "Index12",
            "Index12",
            "Index21",
            "Index212",
            "Index12",
            "Index212",
        };

        const std::string header = "PRAGMA ydb.OptDisableAutoIndexSelection = \"false\";\n";
        for (ui32 i = 0; i < queries.size(); ++i) {
            const std::string query = header + queries[i];
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
            Cout << query << "\n";
            auto result2 = session2.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
            const auto plan = TString{*result2.GetStats()->GetPlan()};
            PrintPlan(plan, /*analyzeMode=*/false);
            const auto ast = TString{*result2.GetStats()->GetAst()};
            Cout << "Plan AST:\n" << ast;

            const auto& expectedIndex = expectedIndexes[i];
            if (expectedIndex.empty()) {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), "query #" << i << " must read the main table, ast:\n" << ast);
                UNIT_ASSERT_C(!plan.Contains("indexImplTable"), "query #" << i << " must read the main table, plan:\n" << plan);
            } else {
                const auto implTable = TString::Join(expectedIndex, "/indexImplTable");
                UNIT_ASSERT_C(ast.Contains(implTable), "query #" << i << " expected index " << expectedIndex << ", ast:\n" << ast);
                UNIT_ASSERT_C(plan.Contains(expectedIndex) && plan.Contains("indexImplTable"), "query #" << i << " expected index " << expectedIndex << ", plan:\n" << plan);
            }
        }
    }

    Y_UNIT_TEST(OlapPredicatePushdown) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto dbSession = db.CreateSession().GetValueSync().GetSession();

        TString schemaQ = R"(
            CREATE TABLE `/Root/t1` (
                a Int64 NOT NULL,
	            b Int64,
                primary key(a)
            ) WITH (STORE = column);
        )";

        auto schemaResult = dbSession.ExecuteSchemeQuery(schemaQ).GetValueSync();
        UNIT_ASSERT_C(schemaResult.IsSuccess(), schemaResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (size_t i = 0; i < 10; ++i) {
            rows.AddListItem()
                .BeginStruct()
                .AddMember("a").Int64(i)
                .AddMember("b").Int64(i + 1)
                .EndStruct();
        }
        rows.EndList();

        auto resultUpsert = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(resultUpsert.IsSuccess(), resultUpsert.GetIssues().ToString());

        const std::vector<TString> results = {R"([[1;[2]]])", R"([[0;[1]];[1;[2]]])", R"([[0;[1]];[1;[2]];[2;[3]];[3;[4]];[4;[5]];[5;[6]];[6;[7]];[7;[8]];[8;[9]]])"};

        const std::vector<std::string> queries = {
            R"(
                SELECT t1.a, t1.b FROM `/Root/t1` as t1 WHERE t1.b == 2 order by t1.a;
            )",
            R"(
                SELECT a, b FROM `/Root/t1` WHERE b <= 2 order by a;
            )",
            R"(
                SELECT a, b FROM `/Root/t1` WHERE coalesce(b, 11) < 10 order by a;
            )",
        };

        auto queryClient = kikimr.GetQueryClient();
        for (ui32 i = 0; i < queries.size(); ++i) {
            const auto& query = queries[i];
            auto session = queryClient.GetSession().GetValueSync().GetSession();

            // Explain.
            auto result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_C(ast.find("KqpOlapFilter") != std::string::npos, TStringBuilder() << "Filter not pushed down. Query: " << query);

            // Execute.
            result =
                session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
        }
    }

    Y_UNIT_TEST_TWIN(OlapProjection, Explain) {
        TestOlapProjectionPushdown(Explain);
    }

    Y_UNIT_TEST(OlapProjectionPreservesLiveSourceColumn) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        UNIT_ASSERT(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/docs` (id Int64 NOT NULL, doc JsonDocument, PRIMARY KEY(id))
            PARTITION BY HASH(id) WITH (STORE = COLUMN);
        )").GetValueSync().IsSuccess());
        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto insert = querySession.ExecuteQuery(R"(
            INSERT INTO `/Root/docs` (id, doc) VALUES (1, JsonDocument('{"x":"value"}'));
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        const auto before = GetNewRBOCompileCounters(kikimr);
        const auto result = querySession.ExecuteQuery(R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA Kikimr.OptEnableOlapPushdownProjections = 'true';
            SELECT doc, JSON_VALUE(doc, '$.x') AS x FROM `/Root/docs`;
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 1);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
        const auto& rows = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetColumnsMeta()[0].Type.ToString(), "JsonDocument?");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetColumnsMeta()[1].Type.ToString(), "Utf8?");
        TResultSetParser parser(rows);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser(0).GetOptionalJsonDocument(), R"({"x":"value"})");
        UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser(1).GetOptionalUtf8(), "value");
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST_OCTET(SinglePartitionRowRead, Simple, Broad, NewRbo) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(NewRbo);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableSimpleProgramsSinglePartitionOptimization(Simple);
        config->SetEnableSimpleProgramsSinglePartitionOptimizationBroadPrograms(Broad);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE t (a Int64 NOT NULL, b Int64 NOT NULL, PRIMARY KEY (a))
                WITH (PARTITION_AT_KEYS = (2, 3));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto seed = session.ExecuteQuery("INSERT INTO t (a, b) VALUES (1, 10), (2, 20), (3, 30);",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        const auto check = [&](const TString& query, const TString& expected, bool single) {
            auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            UNIT_ASSERT_C(result.GetStats() && result.GetStats()->GetAst(), query);
            const auto ast = *result.GetStats()->GetAst();
            UNIT_ASSERT_VALUES_EQUAL_C(ast.find(R"("_partition_mode" '"single")") != std::string::npos, single, query << ": " << ast);
            if (single) {
                UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqPhyStage"), 1, ast);
            }
        };
        check("SELECT * FROM t;", "[[1;10];[2;20];[3;30]]", Simple || Broad);
        check("SELECT * FROM t WHERE a >= 2;", "[[2;20];[3;30]]", Simple || Broad);
        check("SELECT a AS x FROM t;", "[[1];[2];[3]]", Broad);
        check("SELECT a + b AS total FROM t;", "[[11];[22];[33]]", Broad);
        check("SELECT * FROM t WHERE b > 10;", "[[2;20];[3;30]]", false);
        check("SELECT a FROM t WHERE b > 10;", "[[2];[3]]", Broad);
        check("SELECT a + b AS total FROM t WHERE b > 10;", "[[22];[33]]", Broad);
        check("SELECT COUNT(*) FROM t;", "[[3u]]", false);
        check("SELECT a FROM t ORDER BY a DESC LIMIT 2;", "[[3];[2]]", false);
    }

    Y_UNIT_TEST_TWIN(SingleKeyRowRead, QueryService) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetDefaultCostBasedOptimizationLevel(0);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableSimpleProgramsSinglePartitionOptimization(false);
        config->SetEnableSimpleProgramsSinglePartitionOptimizationBroadPrograms(false);
        TKikimrRunner kikimr(appConfig);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const auto check = [&](const TString& query, const TString& expected, bool single, const TParams& params = TParamsBuilder().Build()) {
            const auto verify = [&](const auto& result) {
                UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
                CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
                UNIT_ASSERT_C(result.GetStats() && result.GetStats()->GetAst(), query);
                const auto ast = *result.GetStats()->GetAst();
                if (single) {
                    UNIT_ASSERT_STRING_CONTAINS(ast, R"("_partition_mode" '"single")");
                    UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqPhyStage"), 1, query << ": " << ast);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqCnUnionAll"), 1, query << ": " << ast);
                }
            };
            if (QueryService) {
                verify(kikimr.GetQueryClient().ExecuteQuery(query, NQuery::TTxControl::BeginTx().CommitTx(), params,
                    NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync());
            } else {
                verify(session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), params,
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).ExtractValueSync());
            }
        };
        const auto params = TParamsBuilder().AddParam("$key").Uint64(102).Build().Build();
        check("DECLARE $key AS Uint64; SELECT * FROM EightShard WHERE Key = $key;", R"([[[3];[102u];["Value2"]]])", true, params);
        check("DECLARE $key AS Uint64; SELECT Key FROM EightShard WHERE Key BETWEEN $key AND $key;", "[[[102u]]]", true, params);
        check("SELECT Key FROM EightShard WHERE Key >= 102ul AND Key <= 102ul;", "[[[102u]]]", true);
        check("SELECT Value2 FROM Join2 WHERE Key1 = 105 AND Key2 = 'One';", R"([[["Value27"]]])", true);
        check("SELECT Value2 FROM Join2 WHERE Key1 = 105 AND Key2 BETWEEN 'One' AND 'One';", R"([[["Value27"]]])", true);
        check("SELECT Key FROM EightShard WHERE Key = 102 AND Data = 1;", "[]", true);
        check("SELECT Key FROM EightShard WHERE Key = 102 LIMIT 1 OFFSET 1;", "[]", true);
        check("SELECT Key FROM EightShard WHERE Key >= 102ul AND Key < 102ul;", "[]", false);
        check("SELECT Key FROM EightShard WHERE Key > 102ul AND Key <= 102ul;", "[]", false);
        check("SELECT Value2 FROM Join2 WHERE Key1 = 105;", R"([[["Value27"]];[["Value28"]]])", false);
        check("SELECT Value2 FROM Join2 WHERE Key1 = 105 AND Key2 BETWEEN 'One' AND 'Two';", R"([[["Value27"]];[["Value28"]]])", false);
        check("SELECT Key FROM EightShard WHERE Key BETWEEN 103 AND 201;", "[[[103u]];[[201u]]]", false);
        check("SELECT Key FROM EightShard WHERE Key BETWEEN 103 AND 201 LIMIT 2 OFFSET 2;", "[]", false);
        check("SELECT Key FROM EightShard WHERE Key IN (101u, 402u);", "[[[101u]];[[402u]]]", false);

        // Two independent parameters can coincide on one execution and span shards on the next.
        const TString range = "DECLARE $lo AS Uint64; DECLARE $hi AS Uint64; SELECT Key FROM EightShard WHERE Key BETWEEN $lo AND $hi;";
        for (ui64 hi : {103u, 201u}) {
            const auto bounds = TParamsBuilder().AddParam("$lo").Uint64(103).Build().AddParam("$hi").Uint64(hi).Build().Build();
            check(range, hi == 103 ? "[[[103u]]]" : "[[[103u]];[[201u]]]", false, bounds);
        }

        // A nullable key needs computed ranges, but the explicit and implicit limits share one collector.
        const TString optionalKey = "DECLARE $key AS Uint64?; SELECT Key FROM EightShard WHERE Key = $key LIMIT 1;";
        check(optionalKey, "[[[102u]]]", false, TParamsBuilder().AddParam("$key").OptionalUint64(102).Build().Build());
        check(optionalKey, "[]", false, TParamsBuilder().AddParam("$key").OptionalUint64(std::nullopt).Build().Build());
    }

    Y_UNIT_TEST_TWIN(DataQueryRowResultLimit, PhysicalStagePeephole) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetDefaultCostBasedOptimizationLevel(0);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
        config->MutableQueryLimits()->SetResultRowsLimit(2);
        TKikimrRunner kikimr(appConfig);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query, const TParams& params = TParamsBuilder().Build()) {
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), params,
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_C(result.GetStats() && result.GetStats()->GetAst() && result.GetStats()->GetPlan(), query);
            return result;
        };

        // The extra row detects truncation. Both limits count matching rows, including on each shard.
        const TString filtered = "DECLARE $limit AS Uint64; SELECT * FROM TwoShard VIEW PRIMARY KEY WHERE Value2 != 0 LIMIT $limit";
        for (ui64 limit : {0u, 1u, 2u, 4u}) {
            const auto params = TParamsBuilder().AddParam("$limit").Uint64(limit).Build().Build();
            const auto result = execute(filtered + ";", params);
            const auto rows = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(rows.RowsCount(), std::min<ui64>(limit, 2));
            UNIT_ASSERT_VALUES_EQUAL(rows.Truncated(), limit > 2);
            const TString ast{*result.GetStats()->GetAst()};
            UNIT_ASSERT_C(!ast.Contains("ItemsLimit"), ast);
            UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqCnUnionAll"), 1, ast);
            const TString plan{*result.GetStats()->GetPlan()};
            const auto simplified = GetSimplifiedPlan(plan);
            for (const auto& phase : {"Intermediate", "Final"}) {
                const auto* op = FindOperatorByStringField(simplified, "Phase", phase);
                UNIT_ASSERT_C(op, plan);
                UNIT_ASSERT_VALUES_EQUAL_C(GetStringField(*op, "Limit"), "Min(3,$limit)", plan);
            }
        }
        const auto page = execute(filtered + " OFFSET 2;", TParamsBuilder().AddParam("$limit").Uint64(4).Build().Build());
        UNIT_ASSERT_VALUES_EQUAL(page.GetResultSet(0).RowsCount(), 2);
        UNIT_ASSERT(!page.GetResultSet(0).Truncated());

        const auto checkEmpty = [&](const TString& query) {
            const auto empty = execute(query);
            UNIT_ASSERT_VALUES_EQUAL_C(empty.GetResultSet(0).RowsCount(), 0, query);
            UNIT_ASSERT_C(!empty.GetResultSet(0).Truncated(), query);
            // A broken wide iterator also invalidated the session for the next request.
            const auto next = execute("SELECT Key FROM TwoShard WHERE Key = 1;");
            CompareYson("[[[1u]]]", FormatResultSetYson(next.GetResultSet(0)));
            return TString{*empty.GetStats()->GetAst()};
        };
        const auto emptyAst = checkEmpty("SELECT Key + 1u AS a FROM TwoShard WHERE Key = 1 AND Value2 != 0 "
                                         "LIMIT 3 OFFSET 18446744073709551615ul;");
        UNIT_ASSERT_C(!emptyAst.Contains("/Root/TwoShard"), emptyAst);

        // These bounds simplify after the logical empty-result rule.
        checkEmpty("SELECT Key + 1u AS a FROM TwoShard WHERE Key = 1 LIMIT IF(true, 0ul, 9ul);");
        checkEmpty("SELECT Key + 1u AS a FROM TwoShard WHERE Value2 != 0 "
                   "LIMIT 3 OFFSET IF(true, 18446744073709551615ul, 0ul);");

        const auto emptyCount = execute(R"(
            DECLARE $limit AS Uint64;
            SELECT COUNT(*) FROM (SELECT Key FROM TwoShard WHERE Value2 != 0 LIMIT $limit OFFSET 18446744073709551615ul);
        )", TParamsBuilder().AddParam("$limit").Uint64(3).Build().Build());
        CompareYson("[[0u]]", FormatResultSetYson(emptyCount.GetResultSet(0)));

        const auto foldedCount = execute(R"(
            DECLARE $limit AS Uint64;
            SELECT COUNT(*) FROM (SELECT Key FROM TwoShard WHERE Value2 != 0 LIMIT IF(false, $limit, 0ul));
        )", TParamsBuilder().AddParam("$limit").Uint64(3).Build().Build());
        CompareYson("[[0u]]", FormatResultSetYson(foldedCount.GetResultSet(0)));

        const auto count = execute("SELECT COUNT(*) FROM TwoShard;");
        CompareYson("[[6u]]", FormatResultSetYson(count.GetResultSet(0)));
        const auto ast = *count.GetStats()->GetAst();
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqPhyStage"), 2, ast);
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "DqCnUnionAll"), 1, ast);

        // The subquery limit stays below COUNT. The result cap can run with the final aggregate.
        const auto pageCount = execute("SELECT COUNT(*) FROM (SELECT Key FROM TwoShard WHERE Value2 != 0 LIMIT 3 OFFSET 2);");
        CompareYson("[[2u]]", FormatResultSetYson(pageCount.GetResultSet(0)));
        const auto pageAst = *pageCount.GetStats()->GetAst();
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(pageAst, "DqPhyStage"), 3, pageAst);
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(pageAst, "DqCnUnionAll"), 2, pageAst);

        // All four matches must reach COUNT even though the API requests only three rows.
        const auto allMatches = execute("SELECT COUNT(*) FROM (SELECT Key FROM TwoShard WHERE Value2 != 0 LIMIT 4);");
        CompareYson("[[4u]]", FormatResultSetYson(allMatches.GetResultSet(0)));
        const auto skippedCount = execute("SELECT COUNT(*) FROM (SELECT Key FROM TwoShard WHERE Value2 != 0 LIMIT 4) LIMIT 1 OFFSET 1;");
        CompareYson("[]", FormatResultSetYson(skippedCount.GetResultSet(0)));

        const auto grouped = execute("SELECT Value2, COUNT(*) FROM TwoShard GROUP BY Value2;");
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetResultSet(0).RowsCount(), 2);
        UNIT_ASSERT(grouped.GetResultSet(0).Truncated());

        // Count before API truncation so a per-partition LIMIT cannot look like a global one.
        const auto limitedGroups = execute("SELECT COUNT(*) FROM (SELECT Value2 FROM TwoShard GROUP BY Value2 LIMIT 1);");
        CompareYson("[[1u]]", FormatResultSetYson(limitedGroups.GetResultSet(0)));
    }

    Y_UNIT_TEST_QUAD(ScanQueryRowReader, SourceRead, PhysicalStagePeephole) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableKqpScanQuerySourceRead(SourceRead);
        config->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE t (a Int64 NOT NULL, b String NOT NULL, c Int64 NOT NULL, PRIMARY KEY (a, c))
                WITH (PARTITION_AT_KEYS = (3, 6));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        InsertIntoSchema0(db, "/Root/t", 9);

        const auto before = GetNewRBOCompileCounters(kikimr);

        size_t queries = 0;
        const auto check = [&](const TString& query, const TString& expected, const TString& scanRead,
                               const TParams& params = TParamsBuilder().Build()) {
            ++queries;
            auto stream = db.StreamExecuteScanQuery(query, params,
                TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), query << ": " << stream.GetIssues().ToString());
            const auto result = CollectStreamResult(stream);
            CompareYson(expected, result.ResultSetYson);
            UNIT_ASSERT_C(result.QueryStats && result.Ast, query);
            const auto& ast = *result.Ast;
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("KqpRowsSourceSettings"), SourceRead, query << ": " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("KqpWideReadTable"), !SourceRead, query << ": " << ast);
            if (!SourceRead) {
                UNIT_ASSERT_STRING_CONTAINS(ast, "(" + scanRead + " ");
            }
            return result;
        };

        check("SELECT COUNT(*) FROM t;", "[[9u]]", "KqpWideReadTableRanges");
        const auto key = TParamsBuilder().AddParam("$key").Int64(2).Build().Build();
        const auto point = check("DECLARE $key AS Int64; SELECT * FROM t WHERE a = $key AND c = 3;",
            R"([[2;"2_b";3]])", "KqpWideReadTable", key);
        UNIT_ASSERT_VALUES_EQUAL(point.QueryStats->query_phases_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(point.QueryStats->query_phases(0).affected_shards(), 1);
        // Only a read source can return the single partition directly.
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(*point.Ast, "DqCnUnionAll"), SourceRead ? 0 : 1, *point.Ast);

        check("SELECT a FROM t WHERE a >= 2 ORDER BY a LIMIT 2;", "[[2];[3]]", "KqpWideReadTable");
        // A scan fetcher cannot reverse its input, so it must retain the descending sort.
        check("SELECT a FROM t WHERE a <= 3 ORDER BY a DESC LIMIT 2;", "[[3];[2]]", "KqpWideReadTable");
        // The range list is computed in a separate transaction for either reader.
        check("SELECT a FROM t WHERE a IN (1, 7) ORDER BY a;", "[[1];[7]]", "KqpWideReadTableRanges");

        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT(after.first >= before.first + queries);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST(SysViewKeyRanges) {
        TKikimrRunner kikimr(MakeSysViewSettings().SetNodeCount(2));
        auto db = kikimr.GetTableClient();
        const auto first = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);
        const auto params = TParamsBuilder().AddParam("$node").Uint32(first).Build().Build();
        const auto before = GetNewRBOCompileCounters(kikimr);
        const auto check = [&](const TString& predicate, const TString& expected, const TString& range) {
            const TString query = TStringBuilder() << "DECLARE $node AS Uint32; SELECT NodeId FROM `/Root/.sys/nodes` WHERE " << predicate;
            auto stream = db.StreamExecuteScanQuery(query, params,
                TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), query << ": " << stream.GetIssues().ToString());
            const auto result = CollectStreamResult(stream);
            CompareYsonUnordered(expected, result.ResultSetYson, query);
            UNIT_ASSERT_C(result.Ast, query);
            UNIT_ASSERT_C(result.Ast->Contains("KqpSysViewSourceSettings"), *result.Ast);
            UNIT_ASSERT_C(result.Ast->Contains(range), *result.Ast);
            UNIT_ASSERT_C(!result.Ast->Contains("KqpCnStreamLookup"), *result.Ast);
        };

        check("NodeId = $node", Sprintf("[[[%du]]]", first), "KqlKeyInc");
        check("NodeId = $node AND Host = 'missing'u", "[]", "KqlKeyInc");
        check("NodeId = $node + 1u", Sprintf("[[[%du]]]", first + 1), "RangeFinalize");
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 3);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST(SysViewCompositeKeyRanges) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableCompileCacheView(true);
        TKikimrRunner kikimr(MakeSysViewSettings().SetNodeCount(3).SetUseRealThreads(false).SetFeatureFlags(flags));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto lo = runtime.GetNodeId(0);
        const auto mid = runtime.GetNodeId(1);
        const auto hi = runtime.GetNodeId(2);
        const auto nodesObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
            [&](TEvKqp::TEvListProxyNodesResponse::TPtr& ev) {
                ev->Get()->ProxyNodes = {lo, mid, hi};
            });

        // A post-scan filter returns the same rows. Check which peers actually read their caches.
        THashSet<ui32> requested;
        const auto requestObserver = runtime.AddObserver<IEventHandle>([&](IEventHandle::TPtr& ev) {
            if (ev->Type == TEvKqp::TEvListQueryCacheQueriesRequest::EventType && ev->HasEvent()) {
                const auto& request = ev->Get<TEvKqp::TEvListQueryCacheQueriesRequest>()->Record;
                // A zero limit only checks access on the local node.
                if (!request.HasLimit() || request.GetLimit() != 0) {
                    requested.insert(ev->Cookie);
                }
            }
        });

        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync(); });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto before = GetNewRBOCompileCounters(kikimr);
        const auto bounded = kikimr.RunCall([&] {
            return session.GetSession().ExecuteDataQuery(
                TStringBuilder() << "SELECT QueryId FROM `/Root/.sys/compile_cache_queries` WHERE NodeId > " << lo << " AND NodeId < " << hi,
                TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        UNIT_ASSERT_C(bounded.IsSuccess(), bounded.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(requested.size(), 1u);
        UNIT_ASSERT(requested.contains(mid));

        requested.clear();
        auto params = TParamsBuilder().AddParam("$nodes")
            .EmptyList(TTypeBuilder().Primitive(EPrimitiveType::Uint32).Build()).Build().Build();
        const auto empty = kikimr.RunCall([&] {
            return session.GetSession().ExecuteDataQuery(
                "DECLARE $nodes AS List<Uint32>; SELECT QueryId FROM `/Root/.sys/compile_cache_queries` WHERE NodeId IN $nodes",
                TTxControl::BeginTx().CommitTx(), params).GetValueSync();
        });
        UNIT_ASSERT_C(empty.IsSuccess(), empty.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(empty.GetResultSet(0).RowsCount(), 0u);
        UNIT_ASSERT(requested.empty());
        const auto after = GetNewRBOCompileCounters(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 2);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
    }

    Y_UNIT_TEST(ComputedPointLookup) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetDefaultCostBasedOptimizationLevel(0);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(appConfig);
        auto db = kikimr.GetTableClient();

        const auto check = [&](const TString& query, const TParams& params, const TString& expected, bool lookup) {
            auto stream = db.StreamExecuteScanQuery(query, params,
                TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), query << ": " << stream.GetIssues().ToString());
            const auto result = CollectStreamResult(stream);
            CompareYsonUnordered(expected, result.ResultSetYson, query);
            UNIT_ASSERT_C(result.QueryStats && result.Ast, query);
            UNIT_ASSERT_VALUES_EQUAL_C(result.Ast->Contains("KqpCnStreamLookup"), lookup, query << ": " << *result.Ast);
            if (lookup) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.QueryStats->query_phases_size(), 1, query);
                UNIT_ASSERT_VALUES_EQUAL_C(result.QueryStats->query_phases(0).affected_shards(), 1, query);
            }
        };

        const auto key = TParamsBuilder().AddParam("$key").Uint64(300).Build().Build();
        check("DECLARE $key AS Uint64; SELECT * FROM EightShard WHERE Key = $key + 1;", key, R"([[[3];[301u];["Value1"]]])", true);
        check("DECLARE $key AS Uint64; SELECT Key FROM EightShard WHERE Key = $key + 1ul AND Data = 1;", key, "[]", true);
        check("DECLARE $key AS Uint64; SELECT Key FROM EightShard WHERE Key = $key + 4ul;", key, "[]", true);
        check("DECLARE $key AS Uint64; SELECT Key FROM EightShard WHERE Key = $key;", key, "[]", false);
        check("DECLARE $key AS Uint64; SELECT Key FROM EightShard WHERE Key IN ($key + 1ul, $key + 2ul);", key, "[[[301u]];[[302u]]]", false);
        check("DECLARE $key AS Uint64?; SELECT Key FROM EightShard WHERE Key = $key + 1ul;",
              TParamsBuilder().AddParam("$key").OptionalUint64(std::nullopt).Build().Build(), "[]", false);

        const auto prefix = TParamsBuilder().AddParam("$key").Uint32(104).Build().Build();
        check("DECLARE $key AS Uint32; SELECT Value2 FROM Join2 WHERE Key1 = $key + 1u AND Key2 = 'One';", prefix, R"([[["Value27"]]])", true);
        check("DECLARE $key AS Uint32; SELECT Value2 FROM Join2 WHERE Key1 = $key + 1u;", prefix, R"([[["Value27"]];[["Value28"]]])", false);
    }

    Y_UNIT_TEST(RowReadStageRunsFiltersAndMaps) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Several shards, so that the read has several tasks, and each of them filters its own rows.
        const auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64 NOT NULL,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));

            CREATE TABLE `/Root/dim` (
                a Int64 NOT NULL,
                d Int64 NOT NULL,
                PRIMARY KEY (a)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c] : std::vector<std::tuple<i64, i64, i64>>{{0, 9, 1}, {1, 1, 7}, {1, 2, 5}, {2, 1, 3}, {2, 2, 4}}) {
            rows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("b").Int64(b).AddMember("c").Int64(c).EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        NYdb::TValueBuilder dimRows;
        dimRows.BeginList();
        for (const auto& [a, d] : std::vector<std::pair<i64, i64>>{{1, 100}, {2, 200}}) {
            dimRows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("d").Int64(d).EndStruct();
        }
        dimRows.EndList();
        const auto dimResult = db.BulkUpsert("/Root/dim", dimRows.Build()).GetValueSync();
        UNIT_ASSERT_C(dimResult.IsSuccess(), dimResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            TString Expected;
            // Whether the stage that reads `/Root/t` filters its rows, as in the old optimizer.
            bool Filtered;
            // Whether the ranges of the read are computed in a separate transaction.
            bool ComputedRanges;
        };

        const std::vector<TCase> cases = {
            {"select a, b from `/Root/t` where c > 3", "[[1;1];[1;2];[2;2]]", true, false},
            // A map runs in the read stage too.
            {"select a, b, c * 10 as d from `/Root/t` where c > 3", "[[1;1;70];[1;2;50];[2;2;40]]", true, false},
            {"select a + b as s from `/Root/t`", "[[9];[2];[3];[3];[4]]", false, false},
            // A filter on a non-key column over a literal key range and over computed ones.
            {"select a, b from `/Root/t` where a = 1 and c > 5", "[[1;1]]", true, false},
            {"select a, b from `/Root/t` where a in (0, 2) and c > 3", "[[2;2]]", true, true},
            // The filtered read is the input of an aggregate and of a join.
            {"select count(*) from `/Root/t` where c > 3", "[[3u]]", true, false},
            {"select t.a, t.b, d.d from `/Root/t` as t join `/Root/dim` as d on t.a = d.a where t.c > 3",
                "[[1;1;100];[1;2;100];[2;2;200]]", true, false},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString plan{*explain.GetStats()->GetPlan()};
            NJson::TJsonValue planJson;
            UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
            const auto operators = GetReadStageOperators(planJson.GetMapSafe().at("Plan"), "/Root/t");
            UNIT_ASSERT_C(!operators.empty(), query << ": no stage reads /Root/t, plan: " << plan);
            const bool filtered = std::find(operators.begin(), operators.end(), "Filter") != operators.end();
            UNIT_ASSERT_VALUES_EQUAL_C(filtered, testCase.Filtered, query << ", plan: " << plan);
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("RangeFinalize"), testCase.ComputedRanges, query << ", ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYsonUnordered(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)), query);
        }

        // A system view is read by a row source as well.
        const TString sysViewQuery = R"(PRAGMA YqlSelect = 'force'; select count(*) from `/Root/.sys/nodes` where Host = "::1"u;)";
        auto sysViewResult = querySession.ExecuteQuery(sysViewQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(sysViewResult.IsSuccess(), sysViewResult.GetIssues().ToString());
        CompareYson("[[1u]]", FormatResultSetYson(sysViewResult.GetResultSet(0)));
    }

    Y_UNIT_TEST(SortByKeyOverFilteredRowRead) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Several shards, so that the merge of the read tasks decides the order of the result.
        const auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64 NOT NULL,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c] : std::vector<std::tuple<i64, i64, i64>>{{0, 9, 1}, {1, 1, 7}, {1, 2, 5}, {2, 1, 3}, {2, 2, 4}}) {
            rows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("b").Int64(b).AddMember("c").Int64(c).EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            TString Expected;
            // Whether the read returns its rows in the key order, so that the plan has no sort.
            bool SortedRead;
            // Whether the read takes the limit of the sort.
            bool ReadLimit;
            // Whether the read returns its rows in the reverse key order.
            bool Reverse = false;
        };

        const std::vector<TCase> cases = {
            // A filter drops rows, so the stage takes its limit after the filter.
            {"select a, b from `/Root/t` where c > 3 order by a, b limit 2", "[[1;1];[1;2]]", true, false},
            {"select a, b from `/Root/t` where c > 3 order by a, b", "[[1;1];[1;2];[2;2]]", true, false},
            {"select a, b, c * 10 as d from `/Root/t` where c > 3 order by a, b limit 2", "[[1;1;70];[1;2;50]]", true, false},
            // Without a filter, each task of the read takes the first rows itself.
            {"select a, b from `/Root/t` order by a, b limit 2", "[[0;9];[1;1]]", true, true},
            // A map can rename the sort keys, and the sort keys can skip the point prefix of the key range.
            {"select a as x, b as y from `/Root/t` where c > 3 order by x, y limit 2", "[[1;1];[1;2]]", true, false},
            {"select a, b from `/Root/t` where a = 1 and c > 5 order by b limit 1", "[[1;1]]", true, false},
            // As in the old optimizer, a descending sort by the key is a read in the reverse key order.
            {"select a, b from `/Root/t` order by a desc, b desc limit 2", "[[2;2];[2;1]]", true, true, true},
            {"select a, b from `/Root/t` where c > 3 order by a desc, b desc limit 2", "[[2;2];[1;2]]", true, false, true},
            {"select a, b from `/Root/t` order by a desc, b desc", "[[2;2];[2;1];[1;2];[1;1];[0;9]]", true, false, true},
            {"select a, b from `/Root/t` where a = 1 order by b desc limit 1", "[[1;2]]", true, true, true},
            // Repeated keys keep the first direction and leave distinct tie-breakers in place.
            {"select a, b from `/Root/t` order by c, c", "[[0;9];[2;1];[2;2];[1;2];[1;1]]", false, false},
            {"select a, b from `/Root/t` order by b desc, b, a limit 3", "[[0;9];[1;2];[2;2]]", false, false},
            {"select a, b from `/Root/t` order by a desc, b desc, a limit 2", "[[2;2];[2;1]]", true, true, true},
            // Inlining can bind different aliases to the same column or aggregate result.
            {"select a as x, a as y, b as z from `/Root/t` order by x, y desc, z limit 2", "[[0;0;9];[1;1;1]]", true, true},
            {"select b, count(*) as x, count(*) as y from `/Root/t` group by b order by x, y desc, b limit 2",
                "[[9;1u;1u];[1;2u;2u]]", false, false},
            // The sort stays for keys out of the key order, for a computed key and for keys in both directions.
            {"select a, b from `/Root/t` where c > 3 order by c limit 2", "[[2;2];[1;2]]", false, false},
            {"select a + b as s from `/Root/t` where c > 3 order by s limit 2", "[[2];[3]]", false, false},
            {"select a, b from `/Root/t` order by a desc, b limit 2", "[[2;1];[2;2]]", false, false},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            const auto before = GetNewRBOCompileCounters(kikimr);
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString plan{*explain.GetStats()->GetPlan()};
            NJson::TJsonValue planJson;
            UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
            const auto sorts = CountPlanNodesByKv(planJson, "Name", "Sort") + CountPlanNodesByKv(planJson, "Name", "TopSort");
            UNIT_ASSERT_VALUES_EQUAL_C(sorts == 0, testCase.SortedRead, query << ", plan: " << plan);
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Sorted\""), testCase.SortedRead, query << ", ast: " << ast);
            if (testCase.SortedRead) {
                UNIT_ASSERT_C(ast.Contains("DqCnMerge"), query << ": expected a merge connection out of the read stage, ast: " << ast);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"ItemsLimit\""), testCase.ReadLimit, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Reverse\""), testCase.Reverse, query << ", ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_C(after.first > before.first, query);
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second, query);
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }

        // The first shard has no match. Stop after the two matches on the next shard, including the skipped row.
        auto sequential = querySession.ExecuteQuery(R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA ydb.MaxSequentialReadsInFlight = "1";
            SELECT a, b FROM `/Root/t` WHERE c > 3 ORDER BY a, b LIMIT 1 OFFSET 1;
        )", NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(sequential.IsSuccess(), sequential.GetIssues().ToString());
        CompareYson("[[1;2]]", FormatResultSetYson(sequential.GetResultSet(0)));
        AssertTableStats(sequential, "/Root/t", {.ExpectedReads = 3});
    }

    // NULL is smaller than any value, both in the key order of a datashard table and in the sorts of YQL. So a read in
    // the key order returns NULLs first, as an ascending sort does, and a read in the reverse order returns them last,
    // as a descending sort does.
    Y_UNIT_TEST(SortByNullableKeyOverRowRead) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Several shards, so that the merge of the read tasks decides the order of the result.
        const auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/n` (
                a Int64,
                b Int64,
                c Int64,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c] : std::vector<std::tuple<std::optional<i64>, std::optional<i64>, i64>>{
                {std::nullopt, std::nullopt, 1}, {std::nullopt, 1, 2}, {0, std::nullopt, 3}, {0, 1, 4}, {1, 2, 5}, {2, std::nullopt, 6}}) {
            rows.AddListItem().BeginStruct()
                .AddMember("a").OptionalInt64(a)
                .AddMember("b").OptionalInt64(b)
                .AddMember("c").OptionalInt64(c)
            .EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/n", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        const std::vector<std::pair<TString, TString>> cases = {
            {"select a, b from `/Root/n` order by a desc, b desc", "[[[2];#];[[1];[2]];[[0];[1]];[[0];#];[#;[1]];[#;#]]"},
            {"select a, b from `/Root/n` order by a desc, b desc limit 3", "[[[2];#];[[1];[2]];[[0];[1]]]"},
            {"select a, b from `/Root/n` order by a, b", "[[#;#];[#;[1]];[[0];#];[[0];[1]];[[1];[2]];[[2];#]]"},
            {"select a, b from `/Root/n` order by a, b limit 3", "[[#;#];[#;[1]];[[0];#]]"},
            {"select a, b from `/Root/n` order by a, a desc, b limit 3", "[[#;#];[#;[1]];[[0];#]]"},
            // The second key column after a point of the first one, which can be NULL as well.
            {"select b from `/Root/n` where a = 0 order by b desc", "[[[1]];[#]]"},
            {"select b from `/Root/n` where a is null order by b desc", "[[[1]];[#]]"},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& [sql, expected] : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + sql + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("'\"Sorted\"") && !ast.Contains("TopSort") && !ast.Contains("WideSort") && !ast.Contains("(Sort "),
                query << ": expected a sorted read and no sort, ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    // A top-N read uses an index in sort order and only looks up payload columns for the winning keys.
    Y_UNIT_TEST(TopSortSelectsIndex) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        // Exercise NewRBO's row-table plans without triggering row-table fallback.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Several shards, so that the merge of the read tasks decides the order of the result.
        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                s String,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c, s] : std::vector<std::tuple<i64, i64, std::optional<i64>, std::string>>{
                {0, 9, 5, "e"}, {1, 1, std::nullopt, "d"}, {1, 2, 3, "c"}, {2, 1, 1, "b"}, {2, 2, 4, "a"}}) {
            rows.AddListItem().BeginStruct()
                .AddMember("a").Int64(a)
                .AddMember("b").Int64(b)
                .AddMember("c").OptionalInt64(c)
                .AddMember("s").OptionalString(s)
            .EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        // The indexes are built over the loaded rows.
        for (const auto* index : {"ALTER TABLE `/Root/t` ADD INDEX idx_c GLOBAL ON (c)",
                                  "ALTER TABLE `/Root/t` ADD INDEX idx_s GLOBAL ON (s) COVER (c)"}) {
            schemeResult = session.ExecuteSchemeQuery(index).GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), index << ": " << schemeResult.GetIssues().ToString());
        }

        struct TCase {
            TString Query;
            TString Expected;
            // The table the query reads, a path relative to /Root.
            TString Table;
            // Whether the read uses the key order and takes the limit.
            bool SortedRead;
            bool Reverse = false;
            ui64 LookupRows = 0;
        };

        const std::vector<TCase> cases = {
            // NULLs come first in the key order of the index, as in an ascending sort.
            {"select a, b, c from `/Root/t` order by c limit 2", "[[1;1;#];[2;1;[1]]]", "t/idx_c/indexImplTable", true},
            {"select a, b, c from `/Root/t` order by c desc limit 2", "[[0;9;[5]];[2;2;[4]]]", "t/idx_c/indexImplTable", true, true},
            // The sort keys may continue with the key of the main table, which ends the key of the index.
            {"select c, a from `/Root/t` order by c, a limit 3", "[[#;1];[[1];2];[[3];1]]", "t/idx_c/indexImplTable", true},
            // A map can rename the sort keys.
            {"select a as x, c as y from `/Root/t` order by y limit 2", "[[1;#];[2;[1]]]", "t/idx_c/indexImplTable", true},
            // An index covers its own columns, those of the main table key and those it stores.
            {"select a, b, c from `/Root/t` order by s limit 2", "[[2;2;[4]];[2;1;[1]]]", "t/idx_s/indexImplTable", true},
            // The main table is read in the order of its key without an index.
            {"select a, b, c from `/Root/t` order by a, b limit 2", "[[0;9;[5]];[1;1;#]]", "t", true},
            // The index supplies the winning primary keys before the lookup fetches s.
            {"select a, b, s from `/Root/t` order by c limit 2", "[[1;1;[\"d\"]];[2;1;[\"b\"]]]", "t/idx_c/indexImplTable", true, false, 2},
            {"select a, b, s from `/Root/t` view idx_c order by c limit 2", "[[1;1;[\"d\"]];[2;1;[\"b\"]]]", "t/idx_c/indexImplTable", true, false, 2},
            {"select c as x, s from `/Root/t` order by x desc limit 2 offset 1", "[[[4];[\"a\"]];[[3];[\"c\"]]]", "t/idx_c/indexImplTable", true, true, 3},
            // The first two index entries fail this payload filter. It must run before the limit.
            {"select s from `/Root/t` view idx_c where s = 'c' order by c limit 2", "[[[\"c\"]]]", "t/idx_c/indexImplTable", false},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("(KqpTable '\"/Root/" + testCase.Table + "\""), query << ": expected a read of " << testCase.Table << ", ast: " << ast);
            if (testCase.Table == "t") {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), query << ": expected no index read, ast: " << ast);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Sorted\""), testCase.SortedRead, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("TopSort"), !testCase.SortedRead, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"ItemsLimit\""), testCase.SortedRead, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Reverse\""), testCase.Reverse, query << ", ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
            if (testCase.LookupRows) {
                AssertTableStats(result, "/Root/t", {.ExpectedReads = testCase.LookupRows});
                AssertTableStats(result, "/Root/" + testCase.Table, {.ExpectedReads = testCase.LookupRows});
            }
        }
    }

    // A top-N sort over a non-covering index read whose single range pins the leading index columns reads the index
    // in the order of the sort after that prefix and stops at the limit before the lookup into the main table,
    // e.g. the last line of one document. Other covered orders can bound the lookup after sorting the index rows.
    Y_UNIT_TEST(TopSortAfterPointPrefixBoundsIndexLookup) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/moves` (
                id Int64 NOT NULL,
                doc Int64,
                line Int64,
                payload String,
                PRIMARY KEY (id)
            ) WITH (PARTITION_AT_KEYS = (20, 40));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        // Document 1 has lines 1..50, document 2 has lines 1..5. The primary key does not follow the line order.
        NYdb::TValueBuilder rows;
        rows.BeginList();
        i64 id = 0;
        for (const auto& [doc, lines] : std::vector<std::pair<i64, i64>>{{1, 50}, {2, 5}}) {
            for (i64 line = 1; line <= lines; ++line) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64((id++ * 37) % 55)
                    .AddMember("doc").OptionalInt64(doc)
                    .AddMember("line").OptionalInt64(line)
                    .AddMember("payload").OptionalString("p" + std::to_string(line))
                .EndStruct();
            }
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/moves", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        for (const auto* index : {"ALTER TABLE `/Root/moves` ADD INDEX idx_doc_line GLOBAL UNIQUE ON (doc, line)",
                                  "ALTER TABLE `/Root/moves` ADD INDEX idx_doc_payload GLOBAL ON (doc, payload)",
                                  "ALTER TABLE `/Root/moves` ADD INDEX idx_doc_line_async GLOBAL ASYNC ON (doc, line)"}) {
            schemeResult = session.ExecuteSchemeQuery(index).GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), index << ": " << schemeResult.GetIssues().ToString());
        }

        struct TCase {
            TString Query;
            TString Expected;
            // Whether the index read takes the order and the limit of the sort.
            bool Bounded;
            bool Reverse = false;
            // Number of rows to fetch before OFFSET. An ordered read can also stop the index scan here.
            ui64 LookupRows = 0;
            TString Index = "idx_doc_line";
        };

        const std::vector<TCase> cases = {
            {"select line, payload from `/Root/moves` where doc = 1 order by line desc limit 1", "[[[50];[\"p50\"]]]", true, true, 1},
            {"select line, payload from `/Root/moves` where doc = 1 order by line limit 2", "[[[1];[\"p1\"]];[[2];[\"p2\"]]]", true, false, 2},
            {"select line, payload from `/Root/moves` where doc = 2 order by line desc limit 2 offset 1", "[[[4];[\"p4\"]];[[3];[\"p3\"]]]", true, true, 3},
            // Both indexes need a lookup. Only idx_doc_payload can stop in payload order before fetching line.
            {"select line, payload from `/Root/moves` where doc = 1 order by payload limit 2",
             R"([[[1];["p1"]];[[10];["p10"]]])", true, false, 2, "idx_doc_payload"},
            {"select line, payload from `/Root/moves` where doc = 1 order by doc, payload limit 2",
             R"([[[1];["p1"]];[[10];["p10"]]])", true, false, 2, "idx_doc_payload"},
            {"select line, payload from `/Root/moves` where doc = 2 order by payload desc limit 2 offset 1",
             R"([[[4];["p4"]];[[3];["p3"]]])", true, true, 3, "idx_doc_payload"},
            // The point range fixes doc wherever it occurs in ORDER BY.
            {"select line, payload from `/Root/moves` where doc = 1 order by doc, line limit 2", "[[[1];[\"p1\"]];[[2];[\"p2\"]]]", true, false, 2},
            {"select line, payload from `/Root/moves` view idx_doc_line where doc = 2 order by line desc, doc desc limit 2 offset 1",
             "[[[4];[\"p4\"]];[[3];[\"p3\"]]]", true, true, 3},
            {"select doc, substring(payload, 0, 1) from `/Root/moves` view idx_doc_line where doc = 1 order by doc limit 2",
             "[[[1];[\"p\"]];[[1];[\"p\"]]]", true, false, 2},
            // The next varying key is line. Rank all 50 index entries by id and fetch only two payloads.
            {"select id, payload from `/Root/moves` view idx_doc_line where doc = 1 order by doc, id limit 2", "[[0;[\"p1\"]];[1;[\"p4\"]]]", false, false, 2},
            // A filter on the fetched rows must run before the limit.
            {"select line from `/Root/moves` view idx_doc_line where doc = 1 and payload != 'p50' order by line desc limit 1", "[[[49]]]", false},
            // Several ranges do not return the rows in the order of the sort.
            {"select line from `/Root/moves` where doc in (1, 2) order by line desc limit 1", "[[[50]]]", false},
            // The alias of a computed expression has the same name as an index column but the opposite order.
            {"select payload from (select -line as line, payload from `/Root/moves` view idx_doc_line where doc = 1) as m order by line limit 1",
             "[[[\"p50\"]]]", false},
            // The automatically selected index can rank both ranges together before fetching the payload.
            {"select line, payload from `/Root/moves` where doc in (1, 2) order by line desc limit 1", "[[[50];[\"p50\"]]]", false, false, 1},
            // As in the old optimizer, an asynchronous index is bounded as well: StaleRO gives no consistency guarantee either way.
            {"select line, payload from `/Root/moves` view idx_doc_line_async where doc = 1 order by line desc limit 1", "[[[50];[\"p50\"]]]", true, true, 1, "idx_doc_line_async"},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            const TString indexTable = "/Root/moves/" + testCase.Index + "/indexImplTable";
            UNIT_ASSERT_C(ast.Contains(indexTable), query << ": expected a read of " << indexTable << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"ItemsLimit\""), testCase.Bounded, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Reverse\""), testCase.Reverse, query << ", ast: " << ast);

            // An asynchronous index is read only in StaleRO.
            const auto tx = testCase.Index.EndsWith("_async")
                ? NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx()
                : NYdb::NQuery::TTxControl::NoTx();
            auto result = querySession.ExecuteQuery(query, tx,
                NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
            if (testCase.LookupRows) {
                AssertTableStats(result, "/Root/moves", {.ExpectedReads = testCase.LookupRows});
            }
            if (testCase.Bounded) {
                AssertTableStats(result, indexTable, {.ExpectedReads = testCase.LookupRows});
            }
        }
    }

    Y_UNIT_TEST(TopSortIndexSelectionWithoutCbo) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnRowTables(false);
        config->SetDefaultCostBasedOptimizationLevel(0);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                doc Uint64, id Uint64, tag Uint64, line Uint64, flag Uint64, payload String,
                PRIMARY KEY (doc, id),
                INDEX a GLOBAL ON (tag) COVER (flag, line),
                INDEX b GLOBAL ON (tag, line),
                INDEX by_line GLOBAL ON (doc, line)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto inserted = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/t` (doc, id, tag, line, flag, payload) VALUES
                (1, 3, 1, 0, 0, "zero"), (1, NULL, 1, 1, 1, "one"), (1, 2, 1, 2, 1, "two");
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        struct TCase {
            TString Query;
            TString Index;
            TString Expected;
            bool OrderedLookup = false;
        };
        const std::vector<TCase> cases = {
            // Both indexes require a lookup. The ordered one wins even though only a stores flag.
            // Reject line 0 before applying the limit and keep the row with a NULL primary key component.
            {"select line, payload from t where tag = 1 and flag = 1 order by line limit 1", "b", R"([[[1u];["one"]]])", true},
            // The main table has the same point prefix. Dropping doc prevents order from outranking coverage.
            {"select line, payload from t where doc = 1 order by line limit 1", "", R"([[[0u];["zero"]]])"},
            {"select line, payload from t where doc = 1 order by line limit 1 offset 2", "", R"([[[2u];["two"]]])"},
            // Renaming a column or computing a new one changes the projection even if every input is live.
            {"select doc as d, line, payload from t where doc = 1 order by line limit 1", "", R"([[[1u];[0u];["zero"]]])"},
            {"select doc as d, line, payload from t where doc = 1 order by line limit 1 offset 2", "", R"([[[1u];[2u];["two"]]])"},
            {"select doc, line, Length(payload) as len from t where doc = 1 order by line limit 1", "", "[[[1u];[0u];[4u]]]"},
            // An unchanged projection can use the order even when doc is needed only for sorting.
            {"select doc, line, payload from t where doc = 1 order by line limit 1", "by_line", R"([[[1u];[0u];["zero"]]])"},
            {"select line, payload from t where doc = 1 order by line, doc limit 1", "by_line", R"([[[0u];["zero"]]])"},
            {"select line from t where doc = 1 order by line limit 1", "by_line", "[[[0u]]]"},
        };
        auto client = kikimr.GetQueryClient();
        for (const auto& test : cases) {
            const TString query = "PRAGMA YqlSelect='force'; PRAGMA ydb.EnableOrderPreservingLookupJoin='true'; " + test.Query + ";";
            auto result = client.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(test.Expected, FormatResultSetYson(result.GetResultSet(0)));
            const TString ast{*result.GetStats()->GetAst()};
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("LookupJoinRows"), test.OrderedLookup, query << ": " << ast);
            if (test.OrderedLookup) {
                UNIT_ASSERT_C(!ast.Contains("TopSort"), query << ": " << ast);
            }
            if (test.Index.empty()) {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), query << ": " << ast);
                AssertTableStats(result, "/Root/t", {.ExpectedReads = 3});
            } else {
                UNIT_ASSERT_C(ast.Contains("/Root/t/" + test.Index + "/indexImplTable"), query << ": " << ast);
            }
        }
    }

    // As in the old optimizer, VIEW PRIMARY KEY and disabled automatic index selection keep a read on the main table,
    // both for a filter and for a top-N sort, while an explicit VIEW of an index still reads the index.
    Y_UNIT_TEST(ViewPrimaryKeyKeepsMainTable) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        // Exercise NewRBO's row-table plans without triggering row-table fallback.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c] : std::vector<std::tuple<i64, i64, std::optional<i64>>>{
                {0, 9, 5}, {1, 1, std::nullopt}, {1, 2, 3}, {2, 1, 1}, {2, 2, 4}}) {
            rows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("b").Int64(b).AddMember("c").OptionalInt64(c).EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        // The index is built over the loaded rows.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t` ADD INDEX idx_c GLOBAL ON (c)").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        const TString noAutoIndex = "PRAGMA ydb.OptDisableAutoIndexSelection = 'true'; ";
        struct TCase {
            TString Query;
            TString Expected;
            // Whether the query reads the index.
            bool ReadsIndex;
        };
        const std::vector<TCase> cases = {
            {"select a, b from `/Root/t` where c = 4", "[[2;2]]", true},
            {"select a, b from `/Root/t` view primary key where c = 4", "[[2;2]]", false},
            {noAutoIndex + "select a, b from `/Root/t` where c = 4", "[[2;2]]", false},
            {"select a, b, c from `/Root/t` order by c limit 2", "[[1;1;#];[2;1;[1]]]", true},
            {"select a, b, c from `/Root/t` view primary key order by c limit 2", "[[1;1;#];[2;1;[1]]]", false},
            {noAutoIndex + "select a, b, c from `/Root/t` order by c limit 2", "[[1;1;#];[2;1;[1]]]", false},
            // An explicit index is read whatever the automatic selection does.
            {noAutoIndex + "select a, b from `/Root/t` view idx_c where c = 4", "[[2;2]]", true},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("(KqpTable '\"/Root/t/idx_c/indexImplTable\""), testCase.ReadsIndex,
                query << ", ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    // As in the old optimizer, a read of the index named by VIEW reads the index with the ranges of the predicate and
    // only the columns the query needs, so it looks the rows up in the main table only when the index does not cover
    // them. A lookup join probes the index. Without ranges the whole index is read, with a warning.
    Y_UNIT_TEST(ViewIndexRead) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        // This test checks NewRBO index plans, including joins with row tables.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                s String,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));

            CREATE TABLE `/Root/dim` (
                a Int64,
                d Int64,
                PRIMARY KEY (a)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c, s] : std::vector<std::tuple<i64, i64, std::optional<i64>, std::string>>{
                {0, 9, 5, "e"}, {1, 1, std::nullopt, "d"}, {1, 2, 3, "c"}, {2, 1, 1, "b"}, {2, 2, 4, "a"}}) {
            rows.AddListItem().BeginStruct()
                .AddMember("a").Int64(a)
                .AddMember("b").Int64(b)
                .AddMember("c").OptionalInt64(c)
                .AddMember("s").OptionalString(s)
            .EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        NYdb::TValueBuilder dimRows;
        dimRows.BeginList();
        for (const auto& [a, d] : std::vector<std::pair<i64, i64>>{{1, 10}, {3, 30}, {4, 40}, {7, 70}}) {
            dimRows.AddListItem().BeginStruct().AddMember("a").OptionalInt64(a).AddMember("d").OptionalInt64(d).EndStruct();
        }
        dimRows.EndList();
        const auto dimResult = db.BulkUpsert("/Root/dim", dimRows.Build()).GetValueSync();
        UNIT_ASSERT_C(dimResult.IsSuccess(), dimResult.GetIssues().ToString());

        // The index is built over the loaded rows.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t` ADD INDEX idx_c GLOBAL ON (c)").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            TString Expected;
            // Whether the read of the index takes the ranges of the predicate.
            bool Ranges;
            // Whether the rows found in the index are looked up in the main table.
            bool MainLookup;
            // Whether a lookup join probes the index.
            bool LookupJoin = false;
            // Whether the filter runs on the index, before the rows are looked up in the main table.
            bool FilterOnIndex = false;
        };
        const std::vector<TCase> cases = {
            // The index covers the main table key.
            {"select a, b from `/Root/t` view idx_c where c = 4", "[[2;2]]", true, false},
            {"select a, b, s from `/Root/t` view idx_c where c = 4", "[[2;2;[\"a\"]]]", true, true},
            // The index can not evaluate the rest of the predicate, which filters the rows looked up in the main table.
            {"select a, b, s from `/Root/t` view idx_c where c >= 3 and s = 'a'", "[[2;2;[\"a\"]]]", true, true},
            {"select c from `/Root/t` view idx_c where c > 3 order by c limit 1", "[[[4]]]", true, false},
            {"select a, b from `/Root/t` view idx_c order by a, b", "[[0;9];[1;1];[1;2];[2;1];[2;2]]", false, false},
            {"select a, s from `/Root/t` view idx_c where s = 'b'", "[[2;[\"b\"]]]", false, true},
            // A filter without ranges which needs only the columns of the index runs on the index.
            {"select a, s from `/Root/t` view idx_c where c + 0 = 4", "[[2;[\"a\"]]]", false, true, false, true},
            {"select d.d, t.a, t.b from `/Root/dim` as d join `/Root/t` view idx_c as t on t.c = d.a order by d.d",
                "[[[10];2;1];[[30];1;2];[[40];2;2]]", false, false, true},
            {"select d.d, t.a, t.s from `/Root/dim` as d join `/Root/t` view idx_c as t on t.c = d.a order by d.d",
                "[[[10];2;[\"b\"]];[[30];1;[\"c\"]];[[40];2;[\"a\"]]]", false, true, true},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            UNIT_ASSERT_C(ast.Contains("(KqpTable '\"/Root/t/idx_c/indexImplTable\""), query << ": expected an index read, ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("KqlKey"), testCase.Ranges, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("(KqpTable '\"/Root/t\""), testCase.MainLookup, query << ", ast: " << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("LookupJoinRows"), testCase.LookupJoin, query << ", ast: " << ast);
            if (testCase.MainLookup && !testCase.LookupJoin) {
                // The stage which reads the index comes before the lookup in the plan.
                UNIT_ASSERT_VALUES_EQUAL_C(ast.find("Filter") < ast.find("KqpCnStreamLookup"), testCase.FilterOnIndex,
                    query << ", ast: " << ast);
            }
            const bool wholeIndex = !testCase.Ranges && !testCase.LookupJoin;
            const TString issues{explain.GetIssues().ToString()};
            UNIT_ASSERT_VALUES_EQUAL_C(issues.Contains("Given predicate is not suitable for used index: idx_c"), wholeIndex,
                query << ": " << issues);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST(ExistsDropsSubquerySort) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                c Int64 NOT NULL,
                PRIMARY KEY (a)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, c] : std::vector<std::pair<i64, i64>>{{1, 3}, {2, 1}, {3, 2}}) {
            rows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("c").Int64(c).EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        struct TCase {
            TString Predicate;
            TString Expected;
            // Whether the plan still sorts the rows of the subquery.
            bool Sorted;
        };

        // `c` is not a key, so only a sort can order the rows by it.
        const TString sorted = "select s.a from `/Root/t` as s order by s.c";
        const TString sortedEmpty = "select s.a from `/Root/t` as s where s.c > 5 order by s.c";
        const TString all = "[[1];[2];[3]]";
        const std::vector<TCase> cases = {
            // EXISTS only checks that a row exists, so any row is an answer.
            {"exists (" + sorted + ")", all, false},
            {"not exists (" + sorted + ")", "[]", false},
            {"exists (" + sortedEmpty + ")", "[]", false},
            // The same for an EXISTS that is not a conjunct of the filter.
            {"t.a = 1 or exists (" + sorted + ")", all, false},
            {"t.a = 1 or exists (" + sortedEmpty + ")", "[[1]]", false},
            // A limit written in the subquery depends on the order, whatever is above it.
            {"exists (" + sorted + " limit 1 offset 2)", all, true},
            {"exists (" + sorted + " limit 1 offset 3)", "[]", true},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; select t.a from `/Root/t` as t where " + testCase.Predicate + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString plan{*explain.GetStats()->GetPlan()};
            NJson::TJsonValue planJson;
            UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
            const bool planSorted = CountPlanNodesByKv(planJson, "Name", "Sort") + CountPlanNodesByKv(planJson, "Name", "TopSort") > 0;
            UNIT_ASSERT_VALUES_EQUAL_C(planSorted, testCase.Sorted, query << ", plan: " << plan);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            CompareYsonUnordered(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)), query);
        }
    }

    // As in the old optimizer, a limit over a row table read goes to the read stage, so that each task stops at it.
    // An unsorted read takes a literal or parameter limit and reads one shard at a time.
    Y_UNIT_TEST(RowReadTakesLimit) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // Several shards, so that the read has several of them to read one at a time.
        const auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64 NOT NULL,
                PRIMARY KEY (a, b)
            ) WITH (PARTITION_AT_KEYS = (1, 2));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        for (const auto& [a, b, c] : std::vector<std::tuple<i64, i64, i64>>{{0, 9, 1}, {1, 1, 7}, {1, 2, 5}, {2, 1, 3}, {2, 2, 4}}) {
            rows.AddListItem().BeginStruct().AddMember("a").Int64(a).AddMember("b").Int64(b).AddMember("c").Int64(c).EndStruct();
        }
        rows.EndList();
        const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            // The row order is not defined, so only the number of rows is checked.
            size_t Rows;
            // The limit of the read, empty if the read has none: then the read stage takes the limit itself.
            TString ReadLimit;
        };

        const std::vector<TCase> cases = {
            {"select a, b from `/Root/t` limit 2", 2, "2"},
            // The read also returns the rows that the offset skips.
            {"select a, b from `/Root/t` limit 2 offset 1", 2, "3"},
            {"select a, b, c * 10 as d from `/Root/t` limit 2", 2, "2"},
            // Over a literal key range and over computed ones.
            {"select a, b from `/Root/t` where a = 1 limit 1", 1, "1"},
            {"select a, b from `/Root/t` where a in (0, 2) limit 1", 1, "1"},
            // A filter drops rows after the read, so only the read stage takes the limit.
            {"select a, b from `/Root/t` where c > 3 limit 2", 2, ""},
            // The limit of a subquery, below an aggregate.
            {"select count(*) from (select a from `/Root/t` limit 2)", 1, "2"},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            const TString query = "PRAGMA YqlSelect = 'force'; " + testCase.Query + ";";
            auto explain = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explain.IsSuccess(), query << ": " << explain.GetIssues().ToString());
            const TString ast{*explain.GetStats()->GetAst()};
            if (testCase.ReadLimit.empty()) {
                UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "ItemsLimit"), 0, query << ", ast: " << ast);
                const TString plan{*explain.GetStats()->GetPlan()};
                NJson::TJsonValue planJson;
                UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
                const auto operators = GetReadStageOperators(planJson.GetMapSafe().at("Plan"), "/Root/t");
                UNIT_ASSERT_C(std::find(operators.begin(), operators.end(), "Limit") != operators.end(),
                    query << ": expected a limit in the read stage, plan: " << plan);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "ItemsLimit"), 1, query << ", ast: " << ast);
                // The AST prints a literal with or without quotes.
                UNIT_ASSERT_C(ast.Contains(TStringBuilder() << "(Uint64 '\"" << testCase.ReadLimit << "\")")
                    || ast.Contains(TStringBuilder() << "(Uint64 '" << testCase.ReadLimit << ")"), query << ", ast: " << ast);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'\"Sequential\""), !testCase.ReadLimit.empty(), query << ", ast: " << ast);

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSet(0).RowsCount(), testCase.Rows, query);
        }

        const TString paramQuery = "PRAGMA YqlSelect = 'force'; DECLARE $n AS Uint64; SELECT a, b FROM `/Root/t` LIMIT $n;";
        auto explained = querySession.ExecuteQuery(paramQuery, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const TString ast{*explained.GetStats()->GetAst()};
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(ast, "ItemsLimit"), 1, ast);
        for (ui64 n : {0u, 2u, 8u}) {
            const auto params = NYdb::TParamsBuilder().AddParam("$n").Uint64(n).Build().Build();
            auto result = querySession.ExecuteQuery(paramQuery, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSet(0).RowsCount(), std::min<ui64>(n, 5), n);
        }

        // The pragma overrides the default of one shard for an unsorted read with a limit.
        const TString pragma = R"(PRAGMA YqlSelect = 'force'; PRAGMA ydb.MaxSequentialReadsInFlight = "2"; )";
        auto overrideExplain = querySession.ExecuteQuery(pragma + "SELECT a FROM `/Root/t` LIMIT 1;", NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(overrideExplain.IsSuccess(), overrideExplain.GetIssues().ToString());
        const TString overrideAst{*overrideExplain.GetStats()->GetAst()};
        UNIT_ASSERT_C(overrideAst.Contains("'\"Sequential\" '\"2\"") || overrideAst.Contains("'\"Sequential\" '2)"), overrideAst);

        // A system view has no datashard partitions and ignores the limit of the read.
        const TString sysViewQuery = pragma + "select Host from `/Root/.sys/nodes` limit 1;";
        auto sysViewExplain = querySession.ExecuteQuery(sysViewQuery, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(sysViewExplain.IsSuccess(), sysViewExplain.GetIssues().ToString());
        const TString sysViewAst{*sysViewExplain.GetStats()->GetAst()};
        UNIT_ASSERT_VALUES_EQUAL_C(CountNumberOfCallables(sysViewAst, "ItemsLimit"), 0, sysViewAst);
        UNIT_ASSERT_C(!sysViewAst.Contains("'\"Sequential\""), sysViewAst);
        auto sysViewResult = querySession.ExecuteQuery(sysViewQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(sysViewResult.IsSuccess(), sysViewResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(sysViewResult.GetResultSet(0).RowsCount(), 1);
    }

    // Probe: prints the final AST of row table queries for the old and the new optimizer, to compare them.
    Y_UNIT_TEST(RowTableAstOldVsNew) {
        struct TProbe {
            TString Query;
            // Rows are compared only when the query defines them, a LIMIT without ORDER BY does not.
            bool CompareRows = true;
        };
        const std::vector<TProbe> probes = {
            // Filters and ranges.
            {"select a, b from `/Root/t` where c > 3"},
            {"select a, b from `/Root/t` where a = 1 and c > 5"},
            {"select a, b from `/Root/t` where a in (0, 2) and c > 3"},
            {"select a, b from `/Root/t` where a > 1"},
            {"select a, b from `/Root/t` where a is not null"},
            {"select a, b from `/Root/t` where b = 1"},
            {"select c from `/Root/t` where a = 1 and b = 2"},
            {"select a, b from `/Root/t` where a = 1 or a = 3"},
            {"select c from `/Root/t` where (a = 1 and b = 2) or (a = 2 and b = 1)"},
            {"select a, b from `/Root/t` where a between 1 and 2 and b < 2"},
            {"select c from `/Root/t` where a = 1 and b in (1, 2)"},
            {"select a, b from `/Root/t` where a + 0 = 1"},
            {"select a, b from `/Root/t` where s like 'x%'"},
            {"select a, b from `/Root/t` where a = 1 and b > 1 and c is null"},
            // Sorts and limits.
            {"select a, b from `/Root/t` order by a, b limit 2"},
            {"select a, b from `/Root/t` order by a desc, b desc limit 2"},
            {"select a, b from `/Root/t` where a = 1 order by b limit 1"},
            {"select a, b from `/Root/t` where a = 1 order by b desc limit 1"},
            {"select a, b, c from `/Root/t` order by c limit 2"},
            {"select a, b from `/Root/t` limit 2", false},
            {"select a, b from `/Root/t` where c > 3 limit 2", false},
            {"select a, b from `/Root/t` order by a, b limit 2 offset 1"},
            {"select a, b from `/Root/t` order by a, b"},
            {"select a, b, c from `/Root/t` where a > 0 order by a, b limit 3"},
            {"select a, b from `/Root/t` where a > 0 order by a desc, b desc limit 2"},
            // Aggregates.
            {"select count(*) from `/Root/t`"},
            {"select a, count(*) from `/Root/t` group by a"},
            {"select a, sum(c) from `/Root/t` where a > 0 group by a"},
            {"select min(a), max(a) from `/Root/t`"},
            {"select distinct a from `/Root/t`"},
            {"select count(*) from `/Root/t` where a = 1"},
            // Joins, lookups and subqueries.
            {"select t.a, t.b, d.d from `/Root/t` as t join `/Root/dim` as d on t.c = d.a"},
            {"select t.a, t.b, d.d from `/Root/dim` as d join `/Root/t` as t on t.a = d.a"},
            {"select d.a, t.b from `/Root/dim` as d left join `/Root/t` as t on t.a = d.a"},
            {"select t.c, d.d from `/Root/dim` as d join `/Root/t` as t on t.a = d.a where t.b = 1"},
            {"select t.b, d.d from `/Root/dim` as d join `/Root/t` as t on t.a = d.a where t.c > 3"},
            {"select t.c from `/Root/dim` as d join `/Root/t` as t on t.a = d.a and t.b = d.d"},
            {"select t.a, t.b, d.d from `/Root/t` as t join `/Root/dim` as d on t.c = d.a where d.d > 100"},
            {"select a, b from `/Root/t` where a in (select a from `/Root/dim`)"},
            {"select t.a, t.b from `/Root/t` as t where exists (select 1 from `/Root/dim` as d where d.a = t.a)"},
            {"select t.a, t.b from `/Root/t` as t where not exists (select 1 from `/Root/dim` as d where d.a = t.a)"},
            {"select d.d, t.a, t.b from `/Root/dim` as d join `/Root/t` view idx_c as t on t.c = d.a"},
            // Secondary indexes.
            {"select a, b from `/Root/t` view idx_c where c = 4"},
            {"select a, b from `/Root/t` where c = 4"},
            {"select a, b, s from `/Root/t` view idx_c where c = 4"},
            {"select c from `/Root/t` view idx_c where c > 3 order by c limit 1"},
            {"select c from `/Root/t` view idx_s where s = 'x2'"},
            {"select a, b, s from `/Root/t` view idx_c where c >= 4 and s = 'x4'"},
            {"select a, b from `/Root/t` view idx_c"},
            {"select a, s from `/Root/t` view idx_c where s = 'x3'"},
            {"select a, s from `/Root/t` view idx_c where c + 0 = 4"},
            {"select d.d, t.a, t.s from `/Root/dim` as d join `/Root/t` view idx_c as t on t.c = d.a"},
            {"select d.d, t.a, t.b from `/Root/dim` as d join `/Root/t` view idx_c as t on t.c = d.a where t.c > 1"},
            // Unions and nested selects.
            {"select a from `/Root/t` where a = 1 union all select a from `/Root/t` where a = 2"},
            {"select a from (select a, b from `/Root/t` where a > 0) where b = 1"},
            {"select a, b from `/Root/t` where a = (select max(a) from `/Root/dim`)"},
            // Full reads.
            {"select a, b, c, s from `/Root/t`"},
            {"select a, d from `/Root/dim`"},
        };

        struct TOutcome {
            TString Status;
            TString Ast;
            std::optional<TString> Rows;
        };
        std::vector<TOutcome> outcomes[2];
        for (const bool newRbo : {false, true}) {
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(newRbo);
            appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
            appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
            TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();

            auto schemeResult = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/t` (
                    a Int64,
                    b Int64,
                    c Int64,
                    s String,
                    PRIMARY KEY (a, b)
                ) WITH (PARTITION_AT_KEYS = (1, 2));

                CREATE TABLE `/Root/dim` (
                    a Int64,
                    d Int64,
                    PRIMARY KEY (a)
                );
            )").GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, b, c, s] : std::vector<std::tuple<std::optional<i64>, std::optional<i64>, std::optional<i64>, std::string>>{
                    {std::nullopt, 1, 4, "x0"}, {0, std::nullopt, 9, "y"}, {0, 9, 1, "x1"}, {1, 1, 7, "x2"}, {1, 2, std::nullopt, "z"},
                    {2, 1, 3, "x3"}, {2, 2, 4, "x4"}, {3, 1, 5, "w"}, {3, 2, 6, "x5"}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").OptionalInt64(a)
                    .AddMember("b").OptionalInt64(b)
                    .AddMember("c").OptionalInt64(c)
                    .AddMember("s").OptionalString(s)
                .EndStruct();
            }
            rows.EndList();
            const auto rowsResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

            NYdb::TValueBuilder dimRows;
            dimRows.BeginList();
            for (const auto& [a, d] : std::vector<std::pair<std::optional<i64>, i64>>{{std::nullopt, 0}, {1, 100}, {2, 200}, {4, 400}, {7, 700}}) {
                dimRows.AddListItem().BeginStruct().AddMember("a").OptionalInt64(a).AddMember("d").OptionalInt64(d).EndStruct();
            }
            dimRows.EndList();
            const auto dimResult = db.BulkUpsert("/Root/dim", dimRows.Build()).GetValueSync();
            UNIT_ASSERT_C(dimResult.IsSuccess(), dimResult.GetIssues().ToString());

            // The indexes are built over the loaded rows.
            for (const auto* index : {"ALTER TABLE `/Root/t` ADD INDEX idx_c GLOBAL ON (c)",
                                      "ALTER TABLE `/Root/t` ADD INDEX idx_s GLOBAL ON (s) COVER (c)"}) {
                schemeResult = session.ExecuteSchemeQuery(index).GetValueSync();
                UNIT_ASSERT_C(schemeResult.IsSuccess(), index << ": " << schemeResult.GetIssues().ToString());
            }

            auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            for (const auto& probe : probes) {
                auto result = querySession.ExecuteQuery(probe.Query + ";", NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
                TOutcome outcome;
                if (!result.IsSuccess()) {
                    outcome.Status = "ERROR " + result.GetIssues().ToString();
                } else {
                    outcome.Status = "OK";
                    if (result.GetStats() && result.GetStats()->GetAst()) {
                        outcome.Ast = TString{*result.GetStats()->GetAst()};
                    }
                    if (!result.GetResultSets().empty()) {
                        outcome.Rows = FormatResultSetYson(result.GetResultSet(0));
                    }
                }
                outcomes[newRbo].push_back(std::move(outcome));
            }
        }

        for (size_t i = 0; i < probes.size(); ++i) {
            Cerr << "=== QUERY " << i << ": " << probes[i].Query << Endl;
            for (const bool newRbo : {false, true}) {
                const auto& outcome = outcomes[newRbo][i];
                Cerr << "=== " << (newRbo ? "NEW" : "OLD") << " STATUS " << i << ": " << outcome.Status << Endl;
                Cerr << "=== " << (newRbo ? "NEW" : "OLD") << " AST " << i << Endl << outcome.Ast << Endl;
            }
            Cerr << "=== END " << i << Endl;
        }
        for (size_t i = 0; i < probes.size(); ++i) {
            const auto& oldRows = outcomes[0][i].Rows;
            const auto& newRows = outcomes[1][i].Rows;
            if (probes[i].CompareRows && oldRows && newRows) {
                CompareYsonUnordered(*oldRows, *newRows, probes[i].Query);
            }
        }
    }

    // A top sort over an ordered index lookup with a residual filter: each lookup task applies the limit and a merge
    // connection orders the tasks. The index range spans three index shards, in both directions.
    Y_UNIT_TEST(OrderedIndexLookupMergesShards) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto splitPoint = [](i64 doc, i64 line) {
            return TValueBuilder().BeginTuple()
                .AddElement().OptionalInt64(doc)
                .AddElement().OptionalInt64(line)
            .EndTuple().Build();
        };
        TGlobalIndexSettings indexSettings;
        indexSettings.Partitions = TExplicitPartitions{}.AppendSplitPoints(splitPoint(1, 20)).AppendSplitPoints(splitPoint(1, 40));
        auto table = TTableBuilder()
            .AddNonNullableColumn("id", EPrimitiveType::Int64)
            .AddNullableColumn("doc", EPrimitiveType::Int64)
            .AddNullableColumn("line", EPrimitiveType::Int64)
            .AddNullableColumn("flag", EPrimitiveType::Int64)
            .AddNullableColumn("payload", EPrimitiveType::String)
            .SetPrimaryKeyColumn("id")
            .AddSecondaryIndex(NYdb::NTable::TIndexDescription("idx_doc_line", EIndexType::GlobalSync, {"doc", "line"}, {}, {indexSettings}))
            .AddSecondaryIndex(NYdb::NTable::TIndexDescription("idx_doc_line_async", EIndexType::GlobalAsync, {"doc", "line"}, {}))
            .Build();
        auto createResult = session.CreateTable("/Root/moves", std::move(table)).GetValueSync();
        UNIT_ASSERT_C(createResult.IsSuccess(), createResult.GetIssues().ToString());

        // Document 1 has lines 1..60, every third line has flag 1. The primary key does not follow the line order.
        // BulkUpsert does not accept tables with a synchronous index.
        TStringBuilder upsert;
        upsert << "UPSERT INTO `/Root/moves` (id, doc, line, flag, payload) VALUES ";
        for (i64 line = 1; line <= 60; ++line) {
            upsert << (line > 1 ? ", " : "") << "(" << (line * 37) % 61 << ", 1, " << line << ", " << (line % 3 == 0 ? 1 : 0)
                << ", \"p" << line << "\")";
        }
        auto upsertSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto rowsResult = upsertSession.ExecuteQuery(upsert, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(rowsResult.IsSuccess(), rowsResult.GetIssues().ToString());

        struct TCase {
            TString Query;
            TString Expected;
            bool Ascending;
        };
        const std::vector<TCase> cases = {
            {"select line, payload from `/Root/moves` view idx_doc_line where doc = 1 and line > 10 and flag = 1 order by line limit 5",
             "[[[12];[\"p12\"]];[[15];[\"p15\"]];[[18];[\"p18\"]];[[21];[\"p21\"]];[[24];[\"p24\"]]]", true},
            {"select line, payload from `/Root/moves` view idx_doc_line where doc = 1 and line < 50 and flag = 1 order by line desc limit 5",
             "[[[48];[\"p48\"]];[[45];[\"p45\"]];[[42];[\"p42\"]];[[39];[\"p39\"]];[[36];[\"p36\"]]]", false},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& testCase : cases) {
            for (const auto& [pragmaOn, level] : std::vector<std::pair<bool, int>>{{false, 4}, {true, 4}, {true, 0}}) {
                // The ordered stream does not depend on the CBO level.
                const bool ordered = pragmaOn;
                const TString query = TStringBuilder() << "PRAGMA YqlSelect = \x27" << "force\x27; "
                    << "PRAGMA ydb.CostBasedOptimizationLevel = \"" << level << "\"; "
                    << "PRAGMA ydb.OptOrderedIndexLookupStream = \"" << (pragmaOn ? "true" : "false") << "\"; "
                    << testCase.Query << ";";
                const auto plan = ExecuteExplain(querySession, query);
                NJson::TJsonValue planJson;
                UNIT_ASSERT_C(NJson::ReadJsonTree(plan, &planJson, true), plan);
                if (ordered) {
                    const auto* merge = FindConnectionNode(planJson, "Merge");
                    UNIT_ASSERT_C(merge, query << ": expected a merge connection, plan: " << plan);
                    const auto& sortColumns = (*merge)["SortColumns"].GetArraySafe();
                    UNIT_ASSERT_VALUES_EQUAL_C(sortColumns.size(), 1, plan);
                    UNIT_ASSERT_VALUES_EQUAL_C(sortColumns[0]["Ascending"].GetBooleanSafe(), testCase.Ascending, plan);
                    UNIT_ASSERT_C(!plan.Contains("\"TopSort\""), query << ": expected no top sort, plan: " << plan);
                    UNIT_ASSERT_C(plan.Contains("IndexLookupJoin"), query << ": expected an index lookup join, plan: " << plan);
                }

                auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
                CompareYson(testCase.Expected, FormatResultSetYson(result.GetResultSet(0)));
                const auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
                UNIT_ASSERT_C(explained.IsSuccess() && explained.GetStats() && explained.GetStats()->GetAst(), explained.GetIssues().ToString());
                const TString ast{*explained.GetStats()->GetAst()};
                UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("KeepRowsOrder"), ordered, query << ": " << ast);
                // LIMIT 5: twice the limit, raised to the minimum fetch of 100 input rows.
                UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("'('\"MaxRowsProcessing\" '\"100\")"), ordered, query << ": " << ast);
                if (ordered) {
                    // One lookup task per index shard, so the merge connection really orders several streams.
                    const TString statsPlan{*result.GetStats()->GetPlan()};
                    UNIT_ASSERT_C(statsPlan.Contains("\"Tasks\":3"), query << ": expected three lookup tasks, plan: " << statsPlan);
                }
            }
        }

        // The ordered stream keeps the order only of the lookup it needs: a lookup join that no sort
        // relies on stays unordered.
        auto docsResult = querySession.ExecuteQuery(R"sql(
            CREATE TABLE `/Root/docs` (doc Int64 NOT NULL, PRIMARY KEY (doc));
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(docsResult.IsSuccess(), docsResult.GetIssues().ToString());
        docsResult = querySession.ExecuteQuery("UPSERT INTO `/Root/docs` (doc) VALUES (1), (2);",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(docsResult.IsSuccess(), docsResult.GetIssues().ToString());

        const TString joinQuery = TStringBuilder() << "PRAGMA YqlSelect = \x27" << "force\x27; "
            << "PRAGMA ydb.CostBasedOptimizationLevel = \"4\"; "
            << "PRAGMA ydb.OptOrderedIndexLookupStream = \"true\"; "
            << "PRAGMA ydb.OptimizerHints = \x27JoinType(d m Lookup)\x27; "
            << "select count(*) from `/Root/docs` as d join `/Root/moves` view idx_doc_line as m on d.doc = m.doc "
            << "where m.flag = 1;";
        const auto joinExplained = querySession.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(joinExplained.IsSuccess() && joinExplained.GetStats() && joinExplained.GetStats()->GetAst(),
            joinExplained.GetIssues().ToString());
        const TString joinAst{*joinExplained.GetStats()->GetAst()};
        UNIT_ASSERT_C(joinAst.Contains("LookupJoinRows"), "expected a lookup join: " << joinAst);
        UNIT_ASSERT_C(!joinAst.Contains("KeepRowsOrder"), "lookup join without a sort must stay unordered: " << joinAst);
        UNIT_ASSERT_C(!joinAst.Contains("MaxRowsProcessing"), "lookup join without a limit keeps the node batch: " << joinAst);
        const auto joinResult = querySession.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(joinResult.IsSuccess(), joinResult.GetIssues().ToString());
        CompareYson("[[20u]]", FormatResultSetYson(joinResult.GetResultSet(0)));

        const auto explainAst = [&](const TString& query) {
            const auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess() && explained.GetStats() && explained.GetStats()->GetAst(),
                query << ": " << explained.GetIssues().ToString());
            return TString{*explained.GetStats()->GetAst()};
        };
        const TString pragmas = TStringBuilder() << "PRAGMA YqlSelect = \x27" << "force\x27; "
            << "PRAGMA ydb.CostBasedOptimizationLevel = \"4\"; "
            << "PRAGMA ydb.OptOrderedIndexLookupStream = \"true\"; ";

        // An asynchronous index may lag behind the main table that supplies the sort column, so the top sort stays.
        const TString asyncQuery = pragmas + "select line, payload from `/Root/moves` view idx_doc_line_async "
            "where doc = 1 and line > 10 and flag = 1 order by line limit 5;";
        const TString asyncAst = explainAst(asyncQuery);
        UNIT_ASSERT_C(!asyncAst.Contains("KeepRowsOrder"), asyncQuery << ": " << asyncAst);
        UNIT_ASSERT_C(!asyncAst.Contains("MaxRowsProcessing"), asyncQuery << ": " << asyncAst);

        // The batch is twice the limit, clamped before doubling, so a huge limit cannot wrap it to zero.
        const TString hugeLimitQuery = pragmas + "select line, payload from `/Root/moves` view idx_doc_line "
            "where doc = 1 and line > 10 and flag = 1 order by line limit 9223372036854775808ul;";
        const TString hugeLimitAst = explainAst(hugeLimitQuery);
        UNIT_ASSERT_C(hugeLimitAst.Contains("KeepRowsOrder"), hugeLimitQuery << ": " << hugeLimitAst);
        UNIT_ASSERT_C(hugeLimitAst.Contains("'('\"MaxRowsProcessing\" '\"65536\")"), hugeLimitQuery << ": " << hugeLimitAst);

        // Document 2 has 5000 lines in one index shard and one main-table shard; every 500th line has flag 1.
        // LIMIT 2 needs lines up to 1000: batches of 100, 200, 400, 800 input rows cover them, so the lookup
        // stops well before the 5000 keys and the matches beyond the first batch still come in order.
        TStringBuilder upsertDoc2;
        upsertDoc2 << "UPSERT INTO `/Root/moves` (id, doc, line, flag, payload) VALUES ";
        for (i64 line = 1; line <= 5000; ++line) {
            upsertDoc2 << (line > 1 ? ", " : "") << "(" << 1000 + line << ", 2, " << line << ", " << (line % 500 == 0 ? 1 : 0)
                << ", \"q" << line << "\")";
        }
        const auto doc2Result = upsertSession.ExecuteQuery(upsertDoc2, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(doc2Result.IsSuccess(), doc2Result.GetIssues().ToString());

        const TString sparseQuery = pragmas + "select line, payload from `/Root/moves` view idx_doc_line "
            "where doc = 2 and line > 0 and flag = 1 order by line limit 2;";
        const TString sparseAst = explainAst(sparseQuery);
        UNIT_ASSERT_C(sparseAst.Contains("'('\"MaxRowsProcessing\" '\"100\")"), sparseQuery << ": " << sparseAst);
        const auto sparseResult = querySession.ExecuteQuery(sparseQuery, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(sparseResult.IsSuccess(), sparseResult.GetIssues().ToString());
        CompareYson("[[[500];[\"q500\"]];[[1000];[\"q1000\"]]]", FormatResultSetYson(sparseResult.GetResultSet(0)));
        ui64 mainReads = 0;
        const auto& sparseStats = NYdb::TProtoAccessor::GetProto(*sparseResult.GetStats());
        for (const auto& phase : sparseStats.query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == "/Root/moves") {
                    mainReads += access.reads().rows();
                }
            }
        }
        UNIT_ASSERT_C(mainReads >= 1000 && mainReads < 5000, sparseQuery << ": main table rows read " << mainReads);
    }

}

} // namespace NKikimr::NKqp
