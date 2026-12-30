#include <fmt/format.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/common/kqp_replay_test_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/base/path.h>

#include <ydb/core/tx/datashard/datashard_failpoints.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/testlib/common_helper.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/host/kqp_table_parameters.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/kqp/query_plan/query_plan.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include <util/string/subst.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/iterator/functools.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

static void CheckStatusAfterTimeout(TSession& session, const TString& query, const TTxControl& txControl) {
    const TInstant start = TInstant::Now();
    while (true) {
        auto result = session.ExecuteDataQuery(query, txControl).ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == EStatus::SUCCESS || result.GetStatus() == EStatus::SESSION_BUSY, result.GetIssues().ToString());
        if (result.GetStatus() == EStatus::SUCCESS) {
            break;
        }

        UNIT_ASSERT_C(TInstant::Now() - start < TDuration::Seconds(30), "Unable to cancel processing after client lost");
        // Do not fire too much CPU
        Sleep(TDuration::MilliSeconds(10));
    }
}

static auto ExecuteQueryAndCheckResultSets(NYdb::NQuery::TQueryClient& db, const TString& query, ui32 expectedResultSetsCount, const TString& testCaseName = "")
{
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    TString prefix = testCaseName.empty() ? "" : testCaseName + ": ";
    UNIT_ASSERT_C(result.IsSuccess(), prefix << "Query failed: " << result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), expectedResultSetsCount,
        prefix << "Expected " << expectedResultSetsCount << " result sets, got " << result.GetResultSets().size());
    return result;
}

static THashSet<TString> GetExplainTablePaths(const NJson::TJsonValue& plan) {
    THashSet<TString> paths;
    for (const auto& table : plan["tables"].GetArraySafe()) {
        paths.insert(CanonizePath(table["name"].GetStringSafe()));
    }
    return paths;
}

static void CheckPoolTableAccess(const Ydb::TableStats::QueryStats& stats, std::initializer_list<const char*> tables,
        const TString& query) {
    THashSet<TString> accessed, expected;
    for (const auto& phase : stats.query_phases()) {
        for (const auto& table : phase.table_access()) {
            accessed.insert(CanonizePath(table.name()));
        }
    }
    for (const auto* name : tables) {
        expected.insert(TString("/Root/_temp/") + name);
    }
    UNIT_ASSERT_VALUES_EQUAL_C(accessed, expected, query);
}

static TKikimrSettings PathAliasSettings(bool newRbo, bool allowFallback) {
    NKikimrConfig::TAppConfig appConfig;
    auto& config = *appConfig.MutableTableServiceConfig();
    config.SetEnableNewRBO(newRbo);
    DisableRowTableDmlFallbacks(config);
    config.SetEnableFallbackToYqlOptimizer(allowFallback);
    auto* rule = appConfig.MutableResourcePathPrefixMapping()->AddRules();
    rule->SetSrc("/kfront");
    rule->SetDst("/Root");
    return TKikimrSettings(appConfig).SetWithSampleTables(false);
}

static void CreatePathAliasSource(TKikimrRunner& kikimr) {
    auto tableClient = kikimr.GetTableClient();
    auto session = tableClient.CreateSession().GetValueSync().GetSession();
    auto schemeResult = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/kfront/Source` (Key Uint64 NOT NULL, PRIMARY KEY (Key));
    )").GetValueSync();
    UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

    auto rows = TValueBuilder().BeginList()
        .AddListItem().BeginStruct().AddMember("Key").Uint64(1).EndStruct()
        .EndList().Build();
    auto upsertResult = tableClient.BulkUpsert("/Root/Source", std::move(rows)).GetValueSync();
    UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
}

Y_UNIT_TEST_SUITE(KqpQuery) {
    Y_UNIT_TEST_TWIN(SqlPathAliasesWithNewRbo, NewRbo) {
        TKikimrRunner kikimr(PathAliasSettings(NewRbo, /*allowFallback=*/false));
        CreatePathAliasSource(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/kfront/TableTarget` (Key Uint64 NOT NULL, PRIMARY KEY (Key));
            CREATE TABLE `/kfront/QueryTarget` (Key Uint64 NOT NULL, PRIMARY KEY (Key));
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto prepareResult = session.PrepareDataQuery(R"(
            PRAGMA TablePathPrefix = "/kfront";
            INSERT INTO TableTarget SELECT Key FROM Source;
        )").GetValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto preparedQuery = prepareResult.GetQuery();
        auto tableWriteResult = preparedQuery.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(tableWriteResult.IsSuccess(), tableWriteResult.GetIssues().ToString());

        auto tableReadResult = session.ExecuteDataQuery(R"(
            PRAGMA TablePathPrefix = "/kfront";
            SELECT Key FROM TableTarget;
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(tableReadResult.IsSuccess(), tableReadResult.GetIssues().ToString());
        CompareYson(R"([[1u]])", FormatResultSetYson(tableReadResult.GetResultSet(0)));

        auto queryWriteResult = queryClient.ExecuteQuery(R"(
            INSERT INTO `/kfront/QueryTarget` SELECT Key FROM `/kfront/Source`;
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(queryWriteResult.IsSuccess(), queryWriteResult.GetIssues().ToString());

        auto queryReadResult = queryClient.ExecuteQuery(R"(
            SELECT Key FROM `/Root/QueryTarget`;
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(queryReadResult.IsSuccess(), queryReadResult.GetIssues().ToString());
        CompareYson(R"([[1u]])", FormatResultSetYson(queryReadResult.GetResultSet(0)));

        TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.GetKqpCounters()->GetCounter("Compilation/NewRBO/Success")->Val() > 0, NewRbo);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/NewRBO/Failed")->Val(), 0);
    }

    Y_UNIT_TEST_TWIN(SqlPathAliasesWithNestedViewFallback, NewRbo) {
        // Nested views can still produce SqlProject. Exercise alias resolution
        // across the legacy retry separately from the strict New RBO checks.
        TKikimrRunner kikimr(PathAliasSettings(NewRbo, /*allowFallback=*/true));
        CreatePathAliasSource(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        for (const auto& query : {
            R"(
                CREATE VIEW `/kfront/InnerView` WITH (security_invoker = true) AS
                    SELECT Key FROM `/kfront/Source`;
            )",
            R"(
                CREATE VIEW `/kfront/OuterView` WITH (security_invoker = true) AS
                    SELECT Key FROM `/kfront/InnerView`;
            )",
        }) {
            auto result = queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const TString viewQuery = R"(SELECT Key FROM `/kfront/OuterView`;)";
        auto tableViewResult = session.ExecuteDataQuery(
            viewQuery, TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(tableViewResult.IsSuccess(), tableViewResult.GetIssues().ToString());
        CompareYson(R"([[1u]])", FormatResultSetYson(tableViewResult.GetResultSet(0)));

        auto queryViewResult = queryClient.ExecuteQuery(
            viewQuery, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(queryViewResult.IsSuccess(), queryViewResult.GetIssues().ToString());
        CompareYson(R"([[1u]])", FormatResultSetYson(queryViewResult.GetResultSet(0)));
    }

    Y_UNIT_TEST(PreparedQueryInvalidate) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto prepareResult = session.PrepareDataQuery(Q_(R"(
            SELECT * FROM `/Root/Test`
        )")).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(prepareResult.GetStatus(), EStatus::SUCCESS);

        auto query = prepareResult.GetQuery();

        auto result = query.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        auto alterResult = session.AlterTable("/Root/Test",
            TAlterTableSettings()
                .AppendDropColumns("Comment")
        ).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(alterResult.GetStatus(), EStatus::SUCCESS);

        ui32 retries = 0;
        do {
            ++retries;
            if (retries > 5) {
                UNIT_FAIL("Too many retries.");
            }

            result = query.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        } while (result.GetStatus() == EStatus::UNAVAILABLE || result.GetStatus() == EStatus::ABORTED);

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(counters.RecompileRequestGet()->Val(), 1);
    }

    Y_UNIT_TEST_TWIN(ExtendedTimeOutOfBounds, BulkUpsert) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        auto tableClient = kikimr.GetTableClient();

        {
            const std::string query = R"(
                CREATE TABLE `/Root/TimeTable` (
                    Key UInt32 NOT NULL,
                    V_Date32 Date32,
                    V_Datetime64 Datetime64,
                    V_Timestamp64 Timestamp64,
                    V_Interval64 Interval64,
                    PRIMARY KEY (Key)
                );
            )";
            auto result = queryClient.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto fUpsertAndCheck = [&]<typename T>(ui32 key, T value, bool success) {
            std::string colName;
            if (BulkUpsert) {
                TValueBuilder rows;
                rows.BeginList();
                rows.AddListItem().BeginStruct().AddMember("Key").Uint32(key);
                if constexpr (std::is_same_v<T, TWideDays>) {
                    rows.AddMember("V_Date32").Date32(std::chrono::sys_time<TWideDays>(TWideDays(value)));
                    colName = "V_Date32";
                } else if constexpr (std::is_same_v<T, TWideSeconds>) {
                    rows.AddMember("V_Datetime64").Datetime64(std::chrono::sys_time<TWideSeconds>(TWideSeconds(value)));
                    colName = "V_Datetime64";
                } else if constexpr (std::is_same_v<T, TWideMicroseconds>) {
                    rows.AddMember("V_Timestamp64").Timestamp64(std::chrono::sys_time<TWideMicroseconds>(TWideMicroseconds(value)));
                    colName = "V_Timestamp64";
                } else if constexpr (std::is_same_v<T, i64>) {
                    rows.AddMember("V_Interval64").Interval64(TWideMicroseconds(value));
                    colName = "V_Interval64";
                } else {
                    UNIT_ASSERT_C(false, "Unsupported type");
                }
                rows.EndStruct().EndList();

                auto result = tableClient.BulkUpsert("/Root/TimeTable", rows.Build()).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), success, result.GetIssues().ToString());
            } else {
                auto params = std::move(TParamsBuilder().AddParam("$key").Uint32(key).Build());
                if constexpr (std::is_same_v<T, TWideDays>) {
                    params.AddParam("$param").Date32(std::chrono::sys_time<TWideDays>(TWideDays(value))).Build();
                    colName = "V_Date32";
                } else if constexpr (std::is_same_v<T, TWideSeconds>) {
                    params.AddParam("$param").Datetime64(std::chrono::sys_time<TWideSeconds>(TWideSeconds(value))).Build();
                    colName = "V_Datetime64";
                } else if constexpr (std::is_same_v<T, TWideMicroseconds>) {
                    params.AddParam("$param").Timestamp64(std::chrono::sys_time<TWideMicroseconds>(TWideMicroseconds(value))).Build();
                    colName = "V_Timestamp64";
                } else if constexpr (std::is_same_v<T, i64>) {
                    params.AddParam("$param").Interval64(TWideMicroseconds(value)).Build();
                    colName = "V_Interval64";
                } else {
                    UNIT_ASSERT_C(false, "Unsupported type");
                }

                auto result = queryClient.ExecuteQuery(Sprintf(R"(
                    UPSERT INTO `/Root/TimeTable` (Key, %s) VALUES ($key, $param);
                )", colName.c_str()), NQuery::TTxControl::NoTx(), params.Build()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), success, result.GetIssues().ToString());
            }
        };

        {
            // Date32
            fUpsertAndCheck(1, TWideDays(0), /* success */ true); // Basic
            fUpsertAndCheck(2, TWideDays(NYql::NUdf::MIN_DATE32), /* success */ true); // Min is inclusive
            fUpsertAndCheck(3, TWideDays(NYql::NUdf::MAX_DATE32), /* success */ true); // Max is inclusive
            fUpsertAndCheck(4, TWideDays(NYql::NUdf::MIN_DATE32 - 1), /* success */ false); // Out of bounds
            fUpsertAndCheck(5, TWideDays(NYql::NUdf::MAX_DATE32 + 1), /* success */ false); // Out of bounds
        }

        {
            // Datetime64
            fUpsertAndCheck(11, TWideSeconds(0), /* success */ true); // Basic
            fUpsertAndCheck(12, TWideSeconds(NYql::NUdf::MIN_DATETIME64), /* success */ true); // Min is inclusive
            fUpsertAndCheck(13, TWideSeconds(NYql::NUdf::MAX_DATETIME64), /* success */ true); // Max is inclusive
            fUpsertAndCheck(14, TWideSeconds(NYql::NUdf::MIN_DATETIME64 - 1), /* success */ false); // Out of bounds
            fUpsertAndCheck(15, TWideSeconds(NYql::NUdf::MAX_DATETIME64 + 1), /* success */ false); // Out of bounds
        }

        {
            // Timestamp64
            fUpsertAndCheck(21, TWideMicroseconds(0), /* success */ true); // Basic
            fUpsertAndCheck(22, TWideMicroseconds(NYql::NUdf::MIN_TIMESTAMP64), /* success */ true); // Min is inclusive
            fUpsertAndCheck(23, TWideMicroseconds(NYql::NUdf::MAX_TIMESTAMP64), /* success */ true); // Max is inclusive
            fUpsertAndCheck(24, TWideMicroseconds(NYql::NUdf::MIN_TIMESTAMP64 - 1), /* success */ false); // Out of bounds
            fUpsertAndCheck(25, TWideMicroseconds(NYql::NUdf::MAX_TIMESTAMP64 + 1), /* success */ false); // Out of bounds
        }

        {
            // Interval64
            fUpsertAndCheck(31, static_cast<i64>(0), /* success */ true); // Basic
            fUpsertAndCheck(32, NYql::NUdf::MAX_INTERVAL64, /* success */ true); // Max is inclusive
            fUpsertAndCheck(33, -NYql::NUdf::MAX_INTERVAL64, /* success */ true); // -Max is inclusive
            fUpsertAndCheck(34, NYql::NUdf::MAX_INTERVAL64 + 1, /* success */ false); // Out of bounds
            fUpsertAndCheck(35, -(NYql::NUdf::MAX_INTERVAL64 + 1), /* success */ false); // Out of bounds
        }
    }

    Y_UNIT_TEST_TWIN(DecimalOutOfPrecisionBulk, EnableParameterizedDecimal) {
        TKikimrSettings serverSettings;
        serverSettings.FeatureFlags.SetEnableParameterizedDecimal(EnableParameterizedDecimal);
        serverSettings.WithSampleTables = false;

        TKikimrRunner kikimr(serverSettings);
        auto client = kikimr.GetQueryClient();

        {
            auto ddlResult = client.ExecuteQuery(R"(
                CREATE TABLE DecTest (
                    Key Int32 NOT NULL,
                    Value Decimal(22, 9) NOT NULL,
                    PRIMARY KEY (Key)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(ddlResult.IsSuccess(), ddlResult.GetIssues().ToString());
        }

        // 10000000000000 in Decimal(35, 9), invalid for Decimal(22, 9)
        Ydb::Value value;
        value.set_low_128(1864712049423024128);
        value.set_high_128(542);
        auto invalidValue = TDecimalValue(value, NYdb::TDecimalType(22, 9));

        {
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();

            NYdb::TValueBuilder rows;
            rows.BeginList();
            rows.AddListItem()
                .BeginStruct()
                .AddMember("Key").Int32(1)
                .AddMember("Value").Decimal(TDecimalValue("10", 22, 9))
                .EndStruct();
            rows.AddListItem()
                .BeginStruct()
                .AddMember("Key").Int32(2)
                .AddMember("Value").Decimal(invalidValue)
                .EndStruct();
            rows.AddListItem()
                .BeginStruct()
                .AddMember("Key").Int32(3)
                .AddMember("Value").Decimal(TDecimalValue("10000000000000", 22, 9))
                .EndStruct();
            rows.EndList();

            auto resultUpsert = db.BulkUpsert("/Root/DecTest", rows.Build()).GetValueSync();
            // TODO: Plan A, upsert should fail as provided value is invalid for given type.
            UNIT_ASSERT_C(!resultUpsert.IsSuccess(), resultUpsert.GetIssues().ToString());

            auto tableYson = ReadTableToYson(session, "/Root/DecTest");
            // TODO: Plan B, value for key 2 should be inf, as provided value is out of range
            // for given type.
            CompareYson(R"([])", tableYson);
        }
    }

    Y_UNIT_TEST_TWIN(DecimalOutOfPrecision, EnableParameterizedDecimal) {
        TKikimrSettings serverSettings;
        serverSettings.FeatureFlags.SetEnableParameterizedDecimal(EnableParameterizedDecimal);
        serverSettings.WithSampleTables = false;

        TKikimrRunner kikimr(serverSettings);
        auto client = kikimr.GetQueryClient();

        {
            auto ddlResult = client.ExecuteQuery(Sprintf(R"(
                CREATE TABLE DecTest (
                    Key Int32 NOT NULL,
                    Value Decimal(22, 9),
                   %s
                    PRIMARY KEY (Key)
                );
            )", EnableParameterizedDecimal ? " ValueLarge Decimal(35, 9), " : ""), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(ddlResult.IsSuccess(), ddlResult.GetIssues().ToString());
        }

        // 10000000000000 in Decimal(35, 9), invalid for Decimal(22, 9)
        Ydb::Value value;
        value.set_low_128(1864712049423024128);
        value.set_high_128(542);
        auto invalidValue = TDecimalValue(value, NYdb::TDecimalType(22, 9));

        auto validValue = TDecimalValue(value, NYdb::TDecimalType(35, 9));

        {
            auto params = TParamsBuilder()
                .AddParam("$value").Decimal(invalidValue).Build()
                .Build();

            auto writeResult = client.ExecuteQuery(R"(
                UPSERT INTO DecTest (Key, Value) VALUES
                    (1, CAST(10 AS Decimal(22,9))),
                    (2, $value),
                    (3, $value - CAST(1 AS Decimal(22,9)));
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();

            // TODO: Plan A, query should fail as provided value is invalid for given type.
            UNIT_ASSERT_C(!writeResult.IsSuccess(), writeResult.GetIssues().ToString());
            UNIT_ASSERT_EQUAL_C(writeResult.GetStatus(), EStatus::BAD_REQUEST, writeResult.GetIssues().ToString());

            // TODO: Plan B, value for key 2 should be inf, as provided value is out of range
            // for given type.
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto tableYson = ReadTableToYson(session, "/Root/DecTest");
            CompareYson(R"([])", tableYson);

            if (EnableParameterizedDecimal)
            {
                auto paramsValid = TParamsBuilder()
                    .AddParam("$value").Decimal(validValue).Build()
                    .Build();
                auto writeResult = client.ExecuteQuery(R"(
                    UPSERT INTO DecTest (Key, ValueLarge) VALUES
                        (2, $value);
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), paramsValid).ExtractValueSync();

                // TODO: Plan A, query should fail as provided value is invalid for given type.
                UNIT_ASSERT_C(writeResult.IsSuccess(), writeResult.GetIssues().ToString());
                UNIT_ASSERT_EQUAL_C(writeResult.GetStatus(), EStatus::SUCCESS, writeResult.GetIssues().ToString());

                auto tableYson = ReadTableToYson(session, "/Root/DecTest");
                CompareYson(R"([[[2];#;["10000000000000"]]])", tableYson);
            }

            if (EnableParameterizedDecimal)
            {
                auto writeResult = client.ExecuteQuery(R"(
                    UPSERT INTO DecTest (Key, Value) SELECT Key, ValueLarge as Value FROM DecTest;
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                // TODO: Plan A, query should fail as provided value is invalid for given type.
                UNIT_ASSERT_C(!writeResult.IsSuccess(), writeResult.GetIssues().ToString());
                UNIT_ASSERT_EQUAL_C(writeResult.GetStatus(), EStatus::GENERIC_ERROR, writeResult.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST(QueryCache) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT * FROM `/Root/Test`;
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        auto result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);

        result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), true);
    }

    Y_UNIT_TEST(GenericPlanTableStatsTolerance) {
        const TGenericPlanTableStats reference{100, 200};
        UNIT_ASSERT(reference.Fits({50, 400}));
        UNIT_ASSERT(reference.Fits({200, 100}));
        UNIT_ASSERT(!reference.Fits({49, 200}));
        UNIT_ASSERT(!reference.Fits({100, 401}));
        // A plan with no stored sizes accepts any current sizes.
        UNIT_ASSERT(TGenericPlanTableStats::Compatible({{1, 1}}, {}));
        UNIT_ASSERT(TGenericPlanTableStats::Compatible({{100, 200}}, {reference}));
        UNIT_ASSERT(!TGenericPlanTableStats::Compatible({{49, 200}}, {reference}));
        const TGenericPlanTableStats empty{0, 0};
        UNIT_ASSERT(empty.Fits({0, 0}));
        UNIT_ASSERT(!empty.Fits({1, 0}));
        const TGenericPlanTableStats largest{Max<ui64>(), 0};
        UNIT_ASSERT(largest.Fits({Max<ui64>() / 2 + 1, 0}));
        UNIT_ASSERT(!largest.Fits({Max<ui64>() / 2, 0}));
    }

    Y_UNIT_TEST(GenericPlanJsonBindings) {
        TString error;
        const auto bindings = TTableBindings::Parse(R"({"version":1,"tables":{"__ydb_bind/0":"/Root/pool/a\"b"}})", error);
        UNIT_ASSERT_C(bindings, error);
        NKqpProto::TKqpPhyQuery query;
        query.SetQueryPlan(R"({"Alias":"__ydb_bind/0","Tables":["__ydb_bind/0",{"TableParameter":"__ydb_bind/0","RelativeTo":"/Root"}]})");
        for (int i = 0; i < 2; ++i) {
            query.AddTransactions()->SetPlan(R"({"Path":"/Root/__ydb_bind/0/by_v/indexImplTable","Table":"0/by_v/indexImplTable","Index":"by_v"})");
        }
        query.AddTransactions()->SetPlan(R"({"name":"__ydb_bind/0","Value":null})");
        const auto parameters = TTableParameters::TryCreate(query, *bindings);
        UNIT_ASSERT(parameters);
        UNIT_ASSERT(parameters->Bind(query, *bindings, {}));
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(query.GetQueryPlan(), &plan, true);
        UNIT_ASSERT_VALUES_EQUAL(plan["Alias"].GetStringSafe(), "__ydb_bind/0");
        UNIT_ASSERT_VALUES_EQUAL(plan["Tables"][0].GetStringSafe(), "/Root/pool/a\"b");
        UNIT_ASSERT_VALUES_EQUAL(plan["Tables"][1].GetStringSafe(), "pool/a\"b");
        UNIT_ASSERT_VALUES_EQUAL(query.GetTransactions(0).GetPlan(), query.GetTransactions(1).GetPlan());
        NJson::ReadJsonTree(query.GetTransactions(1).GetPlan(), &plan, true);
        UNIT_ASSERT_VALUES_EQUAL(plan["Table"].GetStringSafe(), "a\"b/by_v/indexImplTable");
        NJson::ReadJsonTree(query.GetTransactions(2).GetPlan(), &plan, true);
        UNIT_ASSERT_VALUES_EQUAL(plan["name"].GetStringSafe(), "/Root/pool/a\"b");

        NKqpProto::TKqpPhyQuery malformed;
        malformed.SetQueryPlan("{");
        UNIT_ASSERT(!TTableParameters::TryCreate(malformed, *bindings));
        malformed.ClearQueryPlan();
        malformed.AddTransactions()->SetPlan("[");
        UNIT_ASSERT(!TTableParameters::TryCreate(malformed, *bindings));
    }

    Y_UNIT_TEST_TWIN(GenericPlanExecutionSettings, NewRbo) {
        TKikimrSettings settings;
        auto replay = std::make_shared<TVector<TString>>();
        settings.SetQueryReplayBackendFactory(std::make_shared<NTest::TTestQueryReplayBackendFactory>(replay));
        settings.FeatureFlags.SetEnableStatistics(true);
        settings.SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        auto& config = *settings.AppConfig.MutableTableServiceConfig();
        config.SetEnableNewRBO(true);
        config.SetEnableFallbackOnRowTables(!NewRbo);
        config.SetUseKqpTasksGraphV2(false);
        config.SetDefaultCostBasedOptimizationLevel(0);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        TKqpCompileResult::TConstPtr compiled;
        TGenericPlanPtr cached;
        bool hasReplay = false;
        size_t statsRequests = 0;
        const auto statsObserver = runtime.AddObserver<NStat::TEvStatistics::TEvGetStatistics>([&](auto& ev) {
            if (ev->Get()->StatType == NStat::EStatType::SIMPLE) {
                ++statsRequests;
            }
        });
        const auto observer = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
            compiled = ev->Get()->CompileResult;
            if (ev->Get()->CapturedGenericPlan) {
                cached = ev->Get()->CapturedGenericPlan;
            }
            // The service forwards a second response without the actor's replay payload.
            hasReplay |= ev->Get()->ReplayMessage.has_value();
        });
        auto run = [&](const TString& path, bool hit) {
            const TString body = "PRAGMA ydb.UseKqpTasksGraphV2 = 'true'; "
                "PRAGMA ydb.UseLlvm = 'false'; SELECT Key FROM ";
            const auto direct = runtime.WaitFuture(client.ExecuteQuery(body + "`" + CanonizePath(path) + "`",
                NQuery::TTxControl::BeginTx().CommitTx()));
            UNIT_ASSERT_C(direct.IsSuccess(), direct.GetIssues().ToString());
            UNIT_ASSERT(compiled && compiled->PreparedQuery);
            NJson::TJsonValue reference;
            NJson::ReadJsonTree(compiled->PreparedQuery->GetPhysicalQuery().GetQueryPlan(), &reference, true);
            compiled.reset();
            hasReplay = false;
            statsRequests = 0;
            const auto sql = BindTables({path}) + body + BoundTable(0);
            const auto result = runtime.WaitFuture(client.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetStats()->GetCompilation()->IsFromCache(), hit);
            UNIT_ASSERT(compiled && compiled->PreparedQuery);
            UNIT_ASSERT_VALUES_EQUAL(compiled->UsedNewRbo, NewRbo);
            UNIT_ASSERT_VALUES_EQUAL(hasReplay, !hit);
            // At CBO 0 the cold compile can fetch statistics, but reuse needs only the schema.
            UNIT_ASSERT_VALUES_EQUAL(statsRequests == 0, hit);
            const auto& holder = *compiled->PreparedQuery;
            // The first execution and subsequent hits must bind a private copy. The template
            // remains independent of the current table even after the second request.
            UNIT_ASSERT(cached && cached->PreparedQuery);
            const auto& physical = holder.GetPhysicalQuery();
            NJson::TJsonValue plan;
            NJson::ReadJsonTree(physical.GetQueryPlan(), &plan, true);
            for (const auto* section : {"Plan", "SimplifiedPlan"}) {
                const auto labels = FindPlanNodes(reference[section], "Table");
                UNIT_ASSERT_C(!labels.empty(), reference);
                UNIT_ASSERT_C(FindPlanNodes(plan[section], "Table") == labels, plan);
            }
            const auto& prototype = cached->PreparedQuery->GetPhysicalQuery();
            UNIT_ASSERT(physical.TransactionsSize() && prototype.TransactionsSize());
            UNIT_ASSERT(physical.GetTransactions(0).TablesSize() && prototype.GetTransactions(0).TablesSize());
            const auto& actual = physical.GetTransactions(0).GetTables(0).GetId();
            const auto& parameter = prototype.GetTransactions(0).GetTables(0).GetId();
            UNIT_ASSERT_VALUES_EQUAL(actual.GetPath(), CanonizePath(path));
            UNIT_ASSERT_VALUES_EQUAL(physical.GetTableInfos(0).GetTableName(), CanonizePath(path));
            UNIT_ASSERT(actual.GetTableId());
            UNIT_ASSERT_VALUES_EQUAL(parameter.GetPath(), "__ydb_bind/0");
            UNIT_ASSERT(!parameter.GetOwnerId() && !parameter.GetTableId() && !parameter.GetVersion());
            UNIT_ASSERT(holder.GetUseKqpTasksGraphV2());
            UNIT_ASSERT(holder.GetLlvmSettings().GetUseLlvmExternalDirective() == false);
        };
        for (const auto* name : {"pool_a", "pool_b"}) {
            const auto created = runtime.WaitFuture(client.ExecuteQuery(TStringBuilder()
                << "CREATE TABLE `/Root/" << name << "/t` (Key Uint64, PRIMARY KEY (Key))", NQuery::TTxControl::NoTx()));
            UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        }
        run("/Root//pool_a/t", false);
        run("/Root//pool_b/t/", true);
        // Progress uses the per-transaction JSON even when only BASIC stats were requested.
        THashSet<TString> paths;
        for (const auto& tx : compiled->PreparedQuery->GetPhysicalQuery().GetTransactions()) {
            NJson::TJsonValue progress;
            NJson::ReadJsonTree(AddExecStatsToTxPlan(tx.GetPlan(), {}, compiled->UsedNewRbo), &progress, true);
            for (const auto& path : FindPlanNodes(progress, "Path")) {
                paths.insert(path.GetStringSafe());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(paths, THashSet<TString>{"/Root/pool_b/t"});
    }

    Y_UNIT_TEST_TWIN(GenericPlanInvalidation, CompileCacheV2) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient(NQuery::TClientSettings()
            .RetrySettings(NQuery::TRetryOperationSettings().MaxRetries(0)));
        const TString sql = BindTables({"/Root/KeyValue2"}) + "SELECT a.Key FROM " + BoundTable(0)
            + " AS a JOIN `/Root/KeyValue` AS b ON a.Value = b.Value";
        auto read = [&] {
            return runtime.WaitFuture(client.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)));
        };
        auto check = [&](bool hit) {
            const auto result = read();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetStats()->GetCompilation()->IsFromCache(), hit);
        };
        // A bad column hint passes binding but fails when the holder builds the output order.
        // The current request must recover, and the next one must be able to publish a new plan.
        {
            bool injected = false;
            auto corrupt = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
                auto& plan = ev->Get()->CapturedGenericPlan;
                if (!plan) {
                    return;
                }
                auto proto = std::make_shared<NKikimrKqp::TPreparedQuery>(*plan->PreparedQuery);
                for (auto& tx : *proto->MutablePhysicalQuery()->MutableTransactions()) {
                    for (auto& result : *tx.MutableResults()) {
                        if (result.HasQueryResultIndex()) {
                            result.AddColumnHints("__missing_column");
                            injected = true;
                        }
                    }
                }
                auto broken = std::make_shared<TGenericPlan>(*plan);
                broken->PreparedQuery = std::move(proto);
                plan = std::move(broken);
            });
            check(false);
            UNIT_ASSERT(injected);
        }
        check(false); // reject and compile without reuse
        check(false); // capture
        check(true);
        {
            // Fail both the lookup and the fallback compilation so it cannot publish a replacement.
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            bool injected = false;
            auto failMetadata = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](auto& ev) {
                auto& result = *ev->Get()->Request;
                for (auto& entry : result.ResultSet) {
                    if (entry.Status == TNavigate::EStatus::Ok && entry.Path == SplitPath("/Root/KeyValue")) {
                        entry.Status = TNavigate::EStatus::LookupError;
                        ++result.ErrorCount;
                        injected = true;
                    }
                }
            });
            const auto failed = read();
            UNIT_ASSERT_VALUES_EQUAL_C(failed.GetStatus(), NYdb::EStatus::UNAVAILABLE, failed.GetIssues().ToString());
            UNIT_ASSERT(injected);
        }
        check(true);

        // Execution errors invalidate both a reused template and one just published on a miss.
        auto failExecution = [&](Ydb::StatusIds::StatusCode error, NYdb::EStatus expected, bool hit) {
            bool injected = false;
            bool reused = false;
            const auto compile = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
                reused |= ev->Get()->Stats.GenericPlanHit;
            });
            const auto fail = runtime.AddObserver<TEvKqpExecuter::TEvTxResponse>([&](auto& ev) {
                auto& record = ev->Get()->Record;
                if (!injected && record.GetResponse().GetStatus() == Ydb::StatusIds::SUCCESS) {
                    record.MutableResponse()->SetStatus(error);
                    injected = true;
                }
            });
            const auto failed = read();
            UNIT_ASSERT(injected);
            UNIT_ASSERT_VALUES_EQUAL_C(failed.GetStatus(), expected, failed.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(reused, hit);
        };
        failExecution(Ydb::StatusIds::SCHEME_ERROR, NYdb::EStatus::ABORTED, true);
        failExecution(Ydb::StatusIds::INTERNAL_ERROR, NYdb::EStatus::INTERNAL_ERROR, false);
        check(false);
        check(true);
    }

    Y_UNIT_TEST_TWIN(GenericPlanJoinWithTableStatistics, NewRbo) {
        NStat::TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.FeatureFlags.SetEnableFdwTempTableCache(true);
            auto& tableService = *settings.AppConfig->MutableTableServiceConfig();
            tableService.SetEnableNewRBO(NewRbo);
            DisableRowTableDmlFallbacks(tableService);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        const auto database = NStat::CreateDatabase(env, "Database");
        TDriver driver(TDriverConfig().SetEndpoint(env.GetEndpoint()).SetDatabase(database).SetDiscoveryMode(EDiscoveryMode::Off));
        auto queryClient = NQuery::TQueryClient(driver);
        const TString prefix = database + "/_temp/stat_";
        const auto dir = env.RunInThreadPool([&] {
            return NYdb::NScheme::TSchemeClient(driver).MakeDirectory(database + "/_temp").GetValueSync();
        });
        UNIT_ASSERT_C(dir.IsSuccess(), dir.GetIssues().ToString());
        for (ui32 table = 1; table <= 4; ++table) {
            const TString path = prefix + ToString(table);
            const ui32 rows = table <= 2 ? 4 : 64;
            NStat::ExecuteYqlScript(env, "CREATE TABLE `" + path + "` (id Uint64 NOT NULL, PRIMARY KEY (id))");
            TValueBuilder values;
            values.BeginList();
            for (ui32 i = 0; i < rows; ++i) {
                values.AddListItem().BeginStruct().AddMember("id").Uint64(i).EndStruct();
            }
            values.EndList();
            const auto write = env.RunInThreadPool([&] {
                return TTableClient(driver).BulkUpsert(path, values.Build()).GetValueSync();
            });
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            NStat::WaitForRowCount(runtime, 1, NStat::ResolvePathId(runtime, path), rows, 60);
        }

        std::shared_ptr<const TGenericPlan> captured;
        auto observer = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
            if (const auto& plan = ev->Get()->CapturedGenericPlan) {
                captured = plan;
            }
        });
        const auto sessionResult = env.RunInThreadPool([&] { return queryClient.GetSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto secondTable = NStat::ResolvePathId(runtime, prefix + "2");
        enum class EPlan { Captured, Reused, Uncached };
        for (ui32 level : {3, 4}) {
            auto join = [&](ui32 table, ui32 expectedRows, EPlan expected) {
                const bool reuse = expected == EPlan::Reused;
                // The self-join names one bound table twice; the binding is absolute.
                const TString sql = TStringBuilder() << BindTables({prefix + ToString(table)})
                    << "PRAGMA ydb.CostBasedOptimizationLevel = \"" << level << "\"; SELECT a.id FROM " << BoundTable(0)
                    << " AS a INNER JOIN " << BoundTable(0) << " AS b ON a.id = b.id";
                captured.reset();
                const auto result = env.RunInThreadPool([&] {
                    return session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx(),
                        NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
                });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT(result.GetStats());
                const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
                UNIT_ASSERT(stats.has_compilation());
                UNIT_ASSERT_VALUES_EQUAL_C(stats.compilation().from_cache(), reuse, sql);
                auto rows = result.GetResultSetParser(0);
                THashSet<ui64> ids;
                while (rows.TryNextRow()) {
                    const auto id = rows.ColumnParser(0).GetUint64();
                    UNIT_ASSERT(id < expectedRows && ids.insert(id).second);
                }
                UNIT_ASSERT_VALUES_EQUAL(ids.size(), expectedRows);
                UNIT_ASSERT_VALUES_EQUAL_C(bool(captured), expected == EPlan::Captured, sql);
                if (captured) {
                    UNIT_ASSERT_VALUES_EQUAL(captured->Sizes.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(captured->Sizes.front().Rows, expectedRows);
                }
            };
            join(1, 4, EPlan::Captured);
            const auto smallPlan = captured;
            {
                // A failed statistics response can still carry the same row count and byte size.
                auto failStats = runtime.AddObserver<NStat::TEvStatistics::TEvGetStatisticsResult>([&](auto& ev) {
                    for (auto& stat : ev->Get()->StatResponses) {
                        if (stat.Req.PathId == secondTable && stat.Simple.RowCount == 4) {
                            stat.Success = false;
                        }
                    }
                });
                join(2, 4, EPlan::Uncached);
            }
            join(2, 4, EPlan::Reused);
            join(3, 64, EPlan::Captured);
            // Same cache key: the new estimate is what forces another compilation.
            UNIT_ASSERT(smallPlan->Key == captured->Key);
            join(4, 64, EPlan::Reused);
        }
        const auto closed = env.RunInThreadPool([&] { return queryClient.DeleteSession(session.GetId()).GetValueSync(); });
        UNIT_ASSERT_C(closed.IsSuccess(), closed.GetIssues().ToString());
    }

    // Tables named tmp_* play the pool tables; the PRAGMA binds them to `__ydb_bind/<n>` in the order
    // of first use. Tables with other names stay fixed. Nothing in KQP depends on the tmp_ spelling.
    Y_UNIT_TEST_TWIN(QueryCacheWithBoundTables, NewRbo) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        DisableRowTableDmlFallbacks(*config.MutableTableServiceConfig());
        TKikimrSettings settings(config);
        settings.SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        settings.FeatureFlags.SetEnableDefaultFromExpression(true);
        TKikimrRunner kikimr(settings);
        auto schema = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        const auto tx = NQuery::TTxControl::BeginTx().CommitTx();

        const auto directory = kikimr.GetSchemeClient().MakeDirectory("/Root/_temp").GetValueSync();
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        auto ddl = [&](const TString& sql) {
            const auto result = schema.ExecuteSchemeQuery(sql).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        constexpr const char* poolC = "tmp_7631c1c1-10fc-49f6-8842-5c0d26c37323";
        constexpr const char* poolD = "tmp_171ad1ee-cd70-4c57-b446-093626061a74";
        for (const auto* name : {"tmp_1", "tmp_2", poolC, poolD, "regular_a", "other_b"}) {
            ddl(TStringBuilder()
                << "CREATE TABLE `/Root/_temp/" << name
                << "` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id))");
        }

        auto write = [&](const TString& sql) {
            auto result = session.ExecuteQuery(sql, tx).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        write(R"(
            UPSERT INTO `/Root/_temp/regular_a` (id, v) VALUES (1ul, 11ul);
            UPSERT INTO `/Root/_temp/other_b` (id, v) VALUES (1ul, 22ul);
            UPSERT INTO `/Root/_temp/tmp_1` (id, v) VALUES (1ul, 11ul);
            UPSERT INTO `/Root/_temp/tmp_2` (id, v) VALUES (1ul, 22ul);
            UPSERT INTO `/Root/_temp/tmp_7631c1c1-10fc-49f6-8842-5c0d26c37323` (id, v) VALUES (1ul, 33ul);
            UPSERT INTO `/Root/_temp/tmp_171ad1ee-cd70-4c57-b446-093626061a74` (id, v) VALUES (1ul, 44ul);
        )");

        const auto ydbCounters = kikimr.GetTestServer().GetRuntime()->GetAppData().Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(ydbCounters);
        const auto hits = ydbCounters->FindNamedCounter("name", "table.query.compilation.generic_plan_hits");
        UNIT_ASSERT(hits);
        enum class EHit { Miss, Exact, GenericPlan };
        auto checkQuery = [&](const TString& query, std::optional<EHit> hit, const char* expected,
                std::initializer_list<const char*> tables = {}, std::optional<ui64> value = {}) {
            TParamsBuilder params;
            if (value) {
                params.AddParam("$const_0").Uint64(*value).Build();
            }
            const auto before = hits->Val();
            auto result = session.ExecuteQuery(query, tx, params.Build(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            UNIT_ASSERT(result.GetStats());
            const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT(stats.has_compilation());
            if (tables.size()) {
                CheckPoolTableAccess(stats, tables, query);
            }
            if (hit) {
                UNIT_ASSERT_VALUES_EQUAL_C(stats.compilation().from_cache(), *hit != EHit::Miss, query);
                UNIT_ASSERT_VALUES_EQUAL_C(hits->Val() - before, *hit == EHit::GenericPlan ? 1 : 0, query);
            }
        };

        // A query text: tmp_ tables become bound names in order of first use, the rest are spelled as paths.
        struct TText {
            TVector<TString> Bound;
            TString Ref(const char* table) {
                if (!TStringBuf(table).StartsWith("tmp_")) {
                    return TStringBuilder() << "`_temp/" << table << "`";
                }
                const size_t index = Bound.size();
                Bound.push_back(TStringBuilder() << "/Root/_temp/" << table);
                return BoundTable(index);
            }
            TString Header() const {
                return BindTables(Bound);
            }
        };
        const TString prelude = R"(PRAGMA TablePathPrefix = "//Root/"; PRAGMA config.flags("DecimalCommonTypeConversionMode", "with_common_type_fixup"); PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";)";
        auto checkJoin = [&](const char* left, const char* right, std::optional<EHit> hit, const char* expected,
                TStringBuf extra = {}, std::optional<ui64> value = {}) {
            TText text;
            const TString l = text.Ref(left), r = text.Ref(right);
            const TString query = TStringBuilder() << text.Header() << prelude
                << (value ? "\nDECLARE $const_0 AS Uint64;" : "")
                << "\nSELECT `t1`.`v` AS `lv`, `t2`.`v` AS `rv` FROM "
                << l << " AS `t1` INNER JOIN " << r << " AS `t2` ON ((`t1`.`id` = `t2`.`id`))" << extra;
            if (extra.empty()) {
                checkQuery(query, hit, expected, {left, right}, value);
            } else {
                checkQuery(query, hit, expected, {}, value);
            }
        };
        // `before` goes after the bindings pragma and in front of the statement.
        auto single = [&](const char* table, TStringBuf before = {}) -> TString {
            TText text;
            const TString ref = text.Ref(table);
            return TStringBuilder() << text.Header() << before << prelude << "\nSELECT t.v FROM " << ref << " AS t";
        };
        checkQuery(single("tmp_1"), EHit::Miss, "[[11u]]", {"tmp_1"});
        // An unused binding prevents plan reuse.
        const TString unused = BindTables({"/Root/_temp/tmp_1", "/Root/_temp/tmp_2"}) + prelude
            + "\nSELECT t.v FROM " + BoundTable(0) + " AS t";
        checkQuery(unused, EHit::Miss, "[[11u]]", {"tmp_1"});
        checkQuery(unused, EHit::Miss, "[[11u]]", {"tmp_1"});
        // Moving the SELECT gives it a new source position. Other bound tables
        // can reuse either layout, including the one with a large leading comment.
        const TString padding = TStringBuilder() << "/*" << TString(70 * 1024, 'x') << "*/ ";
        checkQuery(single(poolD, padding), EHit::Miss, "[[44u]]", {poolD});
        checkQuery(single("tmp_2", padding), EHit::GenericPlan, "[[22u]]", {"tmp_2"});
        checkQuery(single(poolC), EHit::GenericPlan, "[[33u]]", {poolC});
        // A string literal can coincide with the physical path of a subsequent binding.
        auto withLiteral = [&](const char* table) -> TString {
            TText text;
            const TString ref = text.Ref(table);
            return text.Header() + prelude + " SELECT v, '/Root/_temp/tmp_2' AS tag FROM " + ref;
        };
        checkQuery(withLiteral("tmp_1"), EHit::Miss, R"([[11u;"/Root/_temp/tmp_2"]])", {"tmp_1"});
        checkQuery(withLiteral("tmp_2"), EHit::GenericPlan, R"([[22u;"/Root/_temp/tmp_2"]])", {"tmp_2"});
        // A whole executable can have multiple results reading the same bound table.
        auto twoResults = [&](const char* table, bool hit, const char* expected) {
            TText text;
            const TString ref = text.Ref(table);
            const TString sql = text.Header() + prelude + " SELECT v FROM " + ref + "; SELECT v FROM " + ref + " WHERE id = 1ul";
            const auto before = hits->Val();
            const auto result = session.ExecuteQuery(sql, tx).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
            for (const auto& rows : result.GetResultSets()) {
                CompareYsonUnordered(expected, FormatResultSetYson(rows), sql);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(hits->Val() - before, hit ? 1 : 0, sql);
        };
        twoResults("tmp_1", false, "[[11u]]");
        twoResults(poolC, true, "[[33u]]");

        ddl("CREATE TABLE `/Root/_temp/tmp_301` (v Uint64 NOT NULL, id Uint64 NOT NULL, PRIMARY KEY (id))");
        write("UPSERT INTO `/Root/_temp/tmp_301` (id, v) VALUES (1ul, 301ul)");
        twoResults("tmp_301", false, "[[301u]]");

        // Case and underscores in the leading pragma do not affect the key.
        auto otherSpelling = single("tmp_2");
        SubstGlobal(otherSpelling, "PRAGMA ydb.TableBindings = ", "pragma YDB.table_bindings=");
        checkQuery(otherSpelling, EHit::GenericPlan, "[[22u]]", {"tmp_2"});
        auto otherPragma = single("tmp_2");
        SubstGlobal(otherPragma, "Peephole = \"false\"", "Peephole = \"true\"");
        checkQuery(otherPragma, EHit::Miss, "[[22u]]", {"tmp_2"});
        {
            // EXPLAIN after a generic plan hit must still have estimates for the current table.
            const auto explained = session.ExecuteQuery(single(poolC), NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
            UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetPlan());
            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*explained.GetStats()->GetPlan(), &plan, true);
            bool estimated = false;
            for (const auto& operators : FindPlanNodes(plan["Plan"], "Operators")) {
                for (const auto& op : operators.GetArraySafe()) {
                    double rows = 0;
                    if (op["E-Rows"].IsDouble() || (op["E-Rows"].IsString() && TryFromString(op["E-Rows"].GetStringSafe(), rows))) {
                        estimated = true;
                    }
                }
            }
            UNIT_ASSERT_C(estimated, plan);
            const THashSet<TString> expectedPaths{TString("/Root/_temp/") + poolC};
            UNIT_ASSERT_VALUES_EQUAL_C(GetExplainTablePaths(plan), expectedPaths, plan);
        }
        auto leftJoin = [&](const char* left, const char* right) -> TString {
            TText text;
            const TString l = text.Ref(left), r = text.Ref(right);
            return TStringBuilder() << text.Header() << prelude << " SELECT l.v, COALESCE(r.v, 0ul) AS rv FROM " << l
                << " AS l LEFT JOIN " << r << " AS r ON l.v = r.v";
        };
        checkQuery(leftJoin("tmp_1", "tmp_2"), EHit::Miss, "[[11u;0u]]");
        checkQuery(leftJoin(poolC, poolD), EHit::GenericPlan, "[[33u;0u]]");
        auto three = [&](const char* a, const char* b, const char* c) -> TString {
            TText text;
            const TString ra = text.Ref(a), rb = text.Ref(b), rc = text.Ref(c);
            return TStringBuilder() << text.Header() << prelude << " SELECT a.v AS av, b.v AS bv, c.v AS cv FROM " << ra
                << " AS a JOIN " << rb << " AS b ON a.id = b.id JOIN " << rc << " AS c ON b.id = c.id";
        };
        checkQuery(three("tmp_1", "tmp_2", poolC), EHit::Miss, "[[11u;22u;33u]]", {"tmp_1", "tmp_2", poolC});
        checkQuery(three(poolC, poolD, "tmp_1"), EHit::GenericPlan, "[[33u;44u;11u]]", {poolC, poolD, "tmp_1"});

        // Recreating a fixed table invalidates the plan.
        checkJoin("regular_a", "other_b", EHit::Miss, "[[11u;22u]]");
        checkJoin("regular_a", "other_b", EHit::Exact, "[[11u;22u]]");
        checkJoin("tmp_1", "other_b", EHit::Miss, "[[11u;22u]]");
        checkJoin(poolC, "other_b", EHit::GenericPlan, "[[33u;22u]]");
        checkJoin(poolC, "regular_a", EHit::Miss, "[[33u;11u]]");
        ddl("DROP TABLE `/Root/_temp/other_b`");
        ddl("CREATE TABLE `/Root/_temp/other_b` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id))");
        write("UPSERT INTO `/Root/_temp/other_b` (id, v) VALUES (1ul, 99ul)");
        checkJoin(poolD, "other_b", EHit::Miss, "[[44u;99u]]");
        checkJoin("tmp_2", "other_b", EHit::GenericPlan, "[[22u;99u]]");
        checkJoin("tmp_1", "tmp_2", EHit::Miss, "[[11u;22u]]");
        checkJoin(poolC, poolD, EHit::GenericPlan, "[[33u;44u]]");
        checkJoin(poolD, poolC, EHit::GenericPlan, "[[44u;33u]]");
        // Two parameters referring to the same table cannot reuse a plan for distinct tables.
        checkJoin("tmp_1", "tmp_1", EHit::Miss, "[[11u;11u]]");
        constexpr TStringBuf filter = " WHERE t1.v = $const_0";
        checkJoin("tmp_1", "tmp_2", EHit::Miss, "[[11u;22u]]", filter, 11);
        checkJoin(poolC, poolD, EHit::GenericPlan, "[[33u;44u]]", filter, 33);
        checkJoin(poolC, poolD, EHit::GenericPlan, "[]", filter, 11);
        constexpr TStringBuf secondKey = " AND t1.v = t2.v";
        checkJoin("tmp_1", "tmp_2", EHit::Miss, "[]", secondKey);
        checkJoin(poolC, poolD, EHit::GenericPlan, "[]", secondKey);
        checkJoin("tmp_1", "tmp_2", EHit::Miss, "[[11u;22u]]", " WHERE t1.v = 11ul");
        checkJoin(poolC, poolD, EHit::Miss, "[[33u;44u]]", " WHERE t1.v = 33ul");

        // A missing optional parameter is materialized as NULL on both compilation and reuse.
        auto optionalParam = [&](const char* table) -> TString {
            TText text;
            const TString ref = text.Ref(table);
            return TStringBuilder() << text.Header() << prelude << "\nDECLARE $opt AS Uint64?; SELECT t.v FROM " << ref
                << " AS t WHERE t.v = ($opt ?? 11ul)";
        };
        checkQuery(optionalParam("tmp_1"), EHit::Miss, "[[11u]]", {"tmp_1"});
        {
            // Full diagnostics compile privately, even after a generic hit on the same text.
            checkQuery(optionalParam(poolD), EHit::GenericPlan, "[]");
            const auto full = session.ExecuteQuery(optionalParam(poolD), tx,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(full.IsSuccess(), full.GetIssues().ToString());
            const auto& fullStats = TProtoAccessor::GetProto(*full.GetStats());
            UNIT_ASSERT(!fullStats.compilation().from_cache());
            checkQuery(optionalParam(poolD), EHit::GenericPlan, "[]");
            // The JSON escapes slashes: look for the table name and for the execution statistics.
            UNIT_ASSERT_C(TString(fullStats.query_plan()).Contains(poolD), fullStats.query_plan());
            UNIT_ASSERT_C(TString(fullStats.query_plan()).Contains("\"Stats\""), fullStats.query_plan());
        }
        {
            // An unsupported binding has no reusable plan and cannot populate the exact cache.
            TText text;
            const TString ref = text.Ref("tmp_1");
            TString query = TStringBuilder() << text.Header() << prelude << " SELECT a.v FROM " << ref
                << " AS a JOIN `_temp/other_b` AS b ON a.id = b.id";
            SubstGlobal(query, "/Root/_temp/tmp_1", "/Root/_temp/other_b");
            checkQuery(query, EHit::Miss, "[[99u]]", {"other_b"});
            checkQuery(query, EHit::Miss, "[[99u]]", {"other_b"});
        }

        ddl(R"(CREATE TABLE `/Root/_temp/register` (
            id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id), INDEX by_v GLOBAL ON (v)))");
        write("UPSERT INTO `/Root/_temp/register` (id, v) VALUES (101ul, 11ul), (202ul, 22ul), (303ul, 33ul), (404ul, 44ul)");
        auto registerJoin = [&](const char* pool) -> TString {
            TText text;
            const TString ref = text.Ref(pool);
            return TStringBuilder() << text.Header() << prelude << " SELECT r.id FROM " << ref
                << " AS p JOIN `_temp/register` VIEW by_v AS r ON p.v = r.v";
        };
        constexpr auto registerIndex = "register/by_v/indexImplTable";
        checkQuery(registerJoin("tmp_1"), EHit::Miss, "[[101u]]", {"tmp_1", registerIndex});
        checkQuery(registerJoin(poolC), EHit::GenericPlan, "[[303u]]", {poolC, registerIndex});
        ddl("ALTER TABLE `/Root/_temp/register` DROP INDEX by_v");
        ddl("ALTER TABLE `/Root/_temp/register` ADD INDEX by_v GLOBAL ON (v)");
        checkQuery(registerJoin(poolD), EHit::Miss, "[[404u]]", {poolD, registerIndex});
        checkQuery(registerJoin("tmp_2"), EHit::GenericPlan, "[[202u]]", {"tmp_2", registerIndex});

        for (auto* name : {"tmp_101", "tmp_102"}) {
            ddl(TStringBuilder() << "CREATE TABLE `/Root/_temp/" << name
                << "` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id), INDEX by_v GLOBAL UNIQUE ON (v))");
        }
        write("UPSERT INTO `/Root/_temp/tmp_101` (id, v) VALUES (1ul, 30ul)");
        write("UPSERT INTO `/Root/_temp/tmp_102` (id, v) VALUES (2ul, 40ul)");
        auto indexQuery = [&](const char* pool) -> TString {
            TText text;
            const TString ref = text.Ref(pool);
            return TStringBuilder() << text.Header() << prelude << " SELECT id, v FROM " << ref << " VIEW by_v";
        };
        // A whole-index scan warns on both optimizers. Reusing the plan would lose the warning.
        for (const auto* table : {"tmp_101", "tmp_102"}) {
            const auto result = session.ExecuteQuery(indexQuery(table) + " ORDER BY v", tx,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_WRONG_INDEX_USAGE), result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetStats()->GetCompilation()->IsFromCache());
        }
        auto readIndex = [&](const char* pool) {
            return indexQuery(pool) + " WHERE v >= 1ul ORDER BY v";
        };
        checkQuery(readIndex("tmp_101"), EHit::Miss, "[[1u;30u]]", {"tmp_101/by_v/indexImplTable"});
        checkQuery(readIndex("tmp_102"), EHit::GenericPlan, "[[2u;40u]]", {"tmp_102/by_v/indexImplTable"});

        // The same insert succeeds in the first table but violates the second table's unique index.
        auto insertUnique = [&](const char* pool) -> TString {
            TText text;
            const TString ref = text.Ref(pool);
            return TStringBuilder() << text.Header() << prelude << " INSERT INTO " << ref << " (id, v) VALUES (3ul, 40ul)";
        };
        write(insertUnique("tmp_101"));
        const auto beforeConflict = hits->Val();
        const auto conflict = session.ExecuteQuery(insertUnique("tmp_102"), tx).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(hits->Val() - beforeConflict, 1);
        checkQuery(readIndex("tmp_101"), EHit::GenericPlan, "[[1u;30u];[3u;40u]]", {"tmp_101/by_v/indexImplTable"});
        checkQuery(readIndex("tmp_102"), EHit::GenericPlan, "[[2u;40u]]", {"tmp_102/by_v/indexImplTable"});

        // Dropping an intermediate column changes the column ID without changing the visible schema.
        ddl("CREATE TABLE `/Root/_temp/tmp_8` (id Uint64 NOT NULL, spare Uint64, v Uint64 NOT NULL, PRIMARY KEY (id))");
        ddl("ALTER TABLE `/Root/_temp/tmp_8` DROP COLUMN spare");
        write("UPSERT INTO `/Root/_temp/tmp_8` (id, v) VALUES (1ul, 70ul)");
        checkJoin("tmp_1", "tmp_8", EHit::Miss, "[[11u;70u]]");

        // Both tmp_6 and tmp_7 use v as their primary key, allowing two rows per join key.
        const TString createPool7 = "CREATE TABLE `/Root/_temp/tmp_7` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (v))";
        ddl("CREATE TABLE `/Root/_temp/tmp_6` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (v))");
        ddl(createPool7);
        write(R"(
            UPSERT INTO `/Root/_temp/tmp_6` (id, v) VALUES (1ul, 71ul), (1ul, 72ul);
            UPSERT INTO `/Root/_temp/tmp_7` (id, v) VALUES (1ul, 81ul), (1ul, 82ul);
        )");
        checkJoin("tmp_1", "tmp_6", EHit::Miss, "[[11u;71u];[11u;72u]]");
        checkJoin(poolC, "tmp_7", EHit::GenericPlan, "[[33u;81u];[33u;82u]]");
        checkJoin("tmp_6", "tmp_1", EHit::Miss, "[[71u;11u];[72u;11u]]");

        // Both primary-key variants remain available under different schema keys.
        checkJoin("tmp_2", poolD, EHit::GenericPlan, "[[22u;44u]]");
        // Recreate tmp_7 with the same schema and path, but new data and a new PathId.
        ddl("DROP TABLE `/Root/_temp/tmp_7`");
        ddl(createPool7);
        write("UPSERT INTO `/Root/_temp/tmp_7` (id, v) VALUES (1ul, 91ul), (1ul, 92ul)");
        checkJoin("tmp_7", poolD, EHit::GenericPlan, "[[91u;44u];[92u;44u]]");
        // Repeat a previously cached query after DDL and check the new rows.
        checkJoin(poolC, "tmp_7", std::nullopt, "[[33u;91u];[33u;92u]]");

        ddl("CREATE TABLE `/Root/_temp/tmp_5` (id Uint64 NOT NULL, v Uint64 NOT NULL, extra Bool, PRIMARY KEY (id))");
        write("UPSERT INTO `/Root/_temp/tmp_5` (id, v) VALUES (1ul, 77ul)");
        checkJoin("tmp_1", "tmp_5", EHit::Miss, "[[11u;77u]]");
        checkJoin(poolC, poolD, EHit::GenericPlan, "[[33u;44u]]");

        auto checkWrite = [&](TStringBuf sql, const char* table, bool hit) {
            TText text;
            TString statement(sql);
            SubstGlobal(statement, "$table", text.Ref(table));
            const auto before = hits->Val();
            write(text.Header() + prelude + " " + statement);
            UNIT_ASSERT_VALUES_EQUAL_C(hits->Val() - before, hit ? 1 : 0, statement);
        };
        for (TStringBuf sql : {TStringBuf("INSERT INTO $table (id, v) VALUES (9ul, 12ul)"),
                               TStringBuf("UPSERT INTO $table (id, v) VALUES (9ul, 23ul)"),
                               TStringBuf("UPDATE $table SET v = v + 1ul WHERE id = 9ul"),
                               TStringBuf("DELETE FROM $table WHERE id = 9ul")}) {
            checkWrite(sql, "tmp_1", false);
            checkWrite(sql, poolC, true);
            const TString expected = sql.StartsWith("INSERT") ? "[[12u]]" : sql.StartsWith("UPSERT") ? "[[23u]]"
                : sql.StartsWith("UPDATE") ? "[[24u]]" : "[]";
            for (const char* table : {"tmp_1", poolC}) {
                checkQuery(single(table) + " WHERE t.id = 9ul", std::nullopt, expected.c_str());
            }
        }

        // A missing value uses the expression compiled for the current schema.
        auto insertDefault = [&](const char* name, unsigned value, bool hit) {
            ddl(TStringBuilder() << "CREATE TABLE `/Root/_temp/" << name
                << "` (id Uint64 NOT NULL, v Uint64 DEFAULT RandomNumber(1) * 0ul + " << value << "ul, PRIMARY KEY (id))");
            checkWrite("INSERT INTO $table (id) VALUES (1ul)", name, hit);
            checkQuery(single(name), std::nullopt, (TStringBuilder() << "[[[" << value << "u]]]").c_str());
        };
        insertDefault("tmp_201", 42, false);
        insertDefault("tmp_202", 42, true);
        insertDefault("tmp_203", 43, false);

        // The base schemas match. Only the key column of the last index differs.
        for (const auto& [table, indexKey] : {std::pair{"tmp_103", "v"}, {"tmp_104", "v"}, {"tmp_105", "g"}}) {
            ddl(TStringBuilder() << "CREATE TABLE `/Root/_temp/" << table
                << "` (id Uint64 NOT NULL, v Uint64 NOT NULL, g Uint64 NOT NULL, PRIMARY KEY (id), INDEX by_v GLOBAL ON ("
                << indexKey << "))");
        }
        write(R"(
            UPSERT INTO `/Root/_temp/tmp_103` (id, v, g) VALUES (1ul, 5ul, 1ul);
            UPSERT INTO `/Root/_temp/tmp_104` (id, v, g) VALUES (1ul, 15ul, 1ul);
            UPSERT INTO `/Root/_temp/tmp_105` (id, v, g) VALUES (1ul, 25ul, 1ul);
        )");
        checkQuery(single("tmp_103"), EHit::Miss, "[[5u]]");
        checkQuery(single("tmp_104"), EHit::GenericPlan, "[[15u]]");
        checkQuery(single("tmp_105"), EHit::Miss, "[[25u]]");

        constexpr TStringBuf updateIndex = "UPDATE $table SET v = v + 10ul WHERE id = 1ul";
        checkWrite(updateIndex, "tmp_103", false);
        checkWrite(updateIndex, "tmp_104", true);
        checkWrite(updateIndex, "tmp_105", false);
        // Read both base rows and both physical indexes after rebinding the UPDATE.
        checkQuery(single("tmp_103") + " WHERE t.id = 1ul AND t.g = 1ul", std::nullopt, "[[15u]]", {"tmp_103"});
        checkQuery(single("tmp_104") + " WHERE t.id = 1ul AND t.g = 1ul", std::nullopt, "[[25u]]", {"tmp_104"});
        checkQuery(readIndex("tmp_103"), std::nullopt, "[[1u;15u]]", {"tmp_103/by_v/indexImplTable"});
        checkQuery(readIndex("tmp_104"), std::nullopt, "[[1u;25u]]", {"tmp_104/by_v/indexImplTable"});
        checkQuery(single("tmp_105") + " WHERE t.id = 1ul AND t.g = 1ul", std::nullopt, "[[35u]]", {"tmp_105"});

        ddl("CREATE TABLE `/Root/_temp/copy` (v Uint64 NOT NULL, PRIMARY KEY (v))");
        constexpr TStringBuf copyRows = "UPSERT INTO `/Root/_temp/copy` SELECT v FROM $table";
        checkWrite(copyRows, "tmp_1", false);
        checkWrite(copyRows, poolC, true);
        checkQuery("SELECT v FROM `/Root/_temp/copy` ORDER BY v", EHit::Miss, "[[11u];[33u]]");
        // Reuse the same pair of physical tables after updating the rows.
        write(R"(
            UPSERT INTO `/Root/_temp/tmp_1` (id, v) VALUES (1ul, 55ul);
            UPSERT INTO `/Root/_temp/tmp_2` (id, v) VALUES (1ul, 66ul);
        )");
        checkJoin("tmp_1", "tmp_2", EHit::GenericPlan, "[[55u;66u]]");

        // The bindings pragma must come first; elsewhere it still binds the names but no plan is shared.
        {
            const TString late = TStringBuilder() << prelude << "\n" << BindTables({"/Root/_temp/tmp_2"}) << "SELECT t.v FROM " << BoundTable(0) << " AS t";
            checkQuery(late, EHit::Miss, "[[66u]]", {"tmp_2"});
        }
        {
            // Rebinding the write to the fixed table adds a dependency absent from the cached plan.
            const auto updateAndRead = [&](const char* table) -> TString {
                return BindTables({TString("/Root/_temp/") + table}) + prelude
                    + " UPSERT INTO " + BoundTable(0) + " (id, v) VALUES (1ul, 20ul);"
                      " SELECT v FROM `/Root/_temp/regular_a` WHERE id = 1ul";
            };
            checkQuery(updateAndRead("tmp_1"), EHit::Miss, "[[11u]]");
            checkQuery(updateAndRead("regular_a"), EHit::Miss, "[[20u]]");
            checkQuery(updateAndRead("tmp_2"), EHit::GenericPlan, "[[20u]]");
        }
    }

    Y_UNIT_TEST_QUAD(GenericPlanCacheIsolation, NewRbo, CompileCacheV2) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetCompileQueryCacheSize(1);
        config.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        DisableRowTableDmlFallbacks(*config.MutableTableServiceConfig());
        TKikimrSettings settings(config);
        settings.SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(settings);
        auto scheme = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto tx = NQuery::TTxControl::BeginTx().CommitTx();
        const auto directory = kikimr.GetSchemeClient().MakeDirectory("/Root/_temp").GetValueSync();
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        for (const auto* name : {"tmp_1", "tmp_2", "tmp_3"}) {
            const auto create = scheme.ExecuteSchemeQuery(TStringBuilder() << "CREATE TABLE `/Root/_temp/"
                << name << "` (id Uint64 NOT NULL, PRIMARY KEY (id))").GetValueSync();
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        }
        const auto ydbCounters = kikimr.GetTestServer().GetRuntime()->GetAppData().Counters->FindSubgroup("counters", "ydb");
        const auto hits = ydbCounters->FindNamedCounter("name", "table.query.compilation.generic_plan_hits");
        UNIT_ASSERT(hits);
        auto select = [&](TStringBuf name, ui64 expectedHits) {
            const auto before = hits->Val();
            const TString sql = TStringBuilder() << BindTables({TString("/Root/_temp/") + name}) << "SELECT id FROM " << BoundTable(0);
            const auto result = session.ExecuteQuery(sql, tx,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache(), expectedHits > 0);
            UNIT_ASSERT_VALUES_EQUAL(hits->Val() - before, expectedHits);
        };
        auto plain = [&](bool hit) {
            const auto result = session.ExecuteQuery("SELECT id FROM `/Root/_temp/tmp_2`", tx,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetStats()->GetCompilation()->IsFromCache(), hit);
        };
        // Generic plans must not evict the only exact entry.
        plain(false);
        TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        const auto rboSuccess = counters.GetKqpCounters()->GetCounter("Compilation/NewRBO/Success");
        const auto before = rboSuccess->Val();
        select("tmp_1", 0);
        UNIT_ASSERT_VALUES_EQUAL(rboSuccess->Val() - before, NewRbo ? 1 : 0);
        select("tmp_1", 1);
        select("tmp_2", 1);
        select("tmp_3", 1);
        UNIT_ASSERT_VALUES_EQUAL(rboSuccess->Val() - before, NewRbo ? 1 : 0);
        plain(true);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/GenericPlanCache/Entries")->Val(), 1);

        // ExecuteDataQuery can return a prepared handle without an explicit PREPARE.
        const auto cached = scheme.ExecuteDataQuery(BindTables({"/Root/_temp/tmp_2"}) + "SELECT id FROM " + BoundTable(0),
            TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
        UNIT_ASSERT_C(cached.IsSuccess(), cached.GetIssues().ToString());
        auto byId = cached.GetQuery();
        UNIT_ASSERT(byId);
        const auto reused = byId->Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(reused.IsSuccess(), reused.GetIssues().ToString());

        // A prepared handle still owns an executable plan addressed by UID.
        auto prepared = scheme.PrepareDataQuery(BindTables({"/Root/_temp/tmp_1"}) + "SELECT id FROM " + BoundTable(0)).GetValueSync();
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetIssues().ToString());
        auto handle = prepared.GetQuery();
        const auto executed = handle.Execute(TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(executed.IsSuccess(), executed.GetIssues().ToString());

        // Replacing the exact entry by UID must not evict the template either.
        select("tmp_1", 1);
    }

    Y_UNIT_TEST_TWIN(GenericPlanDisabledAtZeroCapacity, CompileCacheV2) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetCompileQueryCacheSize(0);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto* path : {"/Root/KeyValue", "/Root/KeyValue2", "/Root/KeyValue"}) {
            const auto result = session.ExecuteQuery(BindTables({path}) + "SELECT Key FROM " + BoundTable(0),
                NQuery::TTxControl::BeginTx().CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetStats()->GetCompilation()->IsFromCache());
        }
    }

    Y_UNIT_TEST_TWIN(BoundViewSchemaChange, NewRbo) {
        TKikimrSettings settings(RowTablePlanConfig(NewRbo));
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        TKikimrRunner kikimr(settings);
        auto schema = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto ddl = [&](const TString& sql) {
            const auto result = schema.ExecuteSchemeQuery(sql).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        // Only the view changes between the bound read and the direct read.
        ddl("CREATE VIEW `/Root/V` WITH (security_invoker = true) AS SELECT Key FROM `/Root/KeyValue`");
        const auto first = session.ExecuteQuery(BindTables({"/Root/V"}) + "SELECT Key FROM " + BoundTable(0),
            NQuery::TTxControl::BeginTx(NQuery::TTxSettings::SerializableRW())).GetValueSync();
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        UNIT_ASSERT(first.GetTransaction());
        ddl("DROP VIEW `/Root/V`");
        ddl("CREATE VIEW `/Root/V` WITH (security_invoker = true) AS SELECT Key FROM `/Root/KeyValue` WHERE Key > 1ul");
        const auto second = session.ExecuteQuery("SELECT Key FROM `/Root/V`",
            NQuery::TTxControl::Tx(*first.GetTransaction())).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), EStatus::ABORTED, second.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(second.GetIssues().ToString(), "Scheme changed for '/Root/V'");
    }

    // Result columns follow the SQL. Accesses, EXPLAIN and errors refer to the physical tables.
    Y_UNIT_TEST_TWIN(BoundTableCompilation, NewRbo) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        config.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        DisableRowTableDmlFallbacks(*config.MutableTableServiceConfig());
        TKikimrSettings settings(config);
        settings.SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        settings.FeatureFlags.SetEnableChecksumTable(true);
        settings.FeatureFlags.SetEnableAsyncReplicationChecksumCheck(true);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.SetEnableTempTables(true);
        TKikimrRunner kikimr(settings);
        auto schema = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto tx = NQuery::TTxControl::BeginTx().CommitTx();

        const auto directory = kikimr.GetSchemeClient().MakeDirectory("/Root/_temp").GetValueSync();
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        auto ddl = [&](const TString& sql) {
            const auto result = schema.ExecuteSchemeQuery(sql).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        constexpr const char* poolC = "tmp_7631c1c1-10fc-49f6-8842-5c0d26c37323";
        for (const auto* name : {"tmp_1", "tmp_2", poolC}) {
            ddl(TStringBuilder() << "CREATE TABLE `/Root/_temp/" << name
                << "` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id))");
        }
        ddl("CREATE TABLE `/Root/_temp/tmp_101` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id), INDEX by_v GLOBAL UNIQUE ON (v))");

        auto write = [&](const TString& sql) {
            const auto result = session.ExecuteQuery(sql, tx).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        write(R"(
            UPSERT INTO `/Root/_temp/tmp_1` (id, v) VALUES (1ul, 11ul);
            UPSERT INTO `/Root/_temp/tmp_2` (id, v) VALUES (1ul, 22ul);
            UPSERT INTO `/Root/_temp/tmp_7631c1c1-10fc-49f6-8842-5c0d26c37323` (id, v) VALUES (1ul, 33ul);
            UPSERT INTO `/Root/_temp/tmp_101` (id, v) VALUES (1ul, 30ul);
        )");

        const TString prelude = R"(PRAGMA TablePathPrefix = "//Root/"; PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false"; )";
        // `bound` lists the physical tables of the bindings, in the order of the logical names.
        auto text = [&](std::initializer_list<const char*> bound, const TString& sql) -> TString {
            TVector<TString> paths;
            for (const auto* name : bound) {
                paths.push_back(TString("/Root/_temp/") + name);
            }
            return BindTables(paths) + prelude + sql;
        };
        auto check = [&](const TString& query, const char* expected, std::initializer_list<const char*> tables) {
            const auto result = session.ExecuteQuery(query, tx,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            CheckPoolTableAccess(TProtoAccessor::GetProto(*result.GetStats()), tables, query);
        };
        const TString b0 = BoundTable(0), b1 = BoundTable(1);
        for (const auto& sql : {
                TString("PRAGMA ydb.TableBindings = '[1]'; SELECT 1"),
                BindTables({"/Root/_temp/tmp_1"}) + text({"tmp_2"}, "SELECT v FROM " + b0),
                text({"tmp_1"}, "SELECT v FROM " + b1),
                text({"tmp_1"}, "SELECT " + b1 + ".id FROM " + b0)}) {
            const auto result = session.ExecuteQuery(sql, tx).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), sql);
        }
        // A single logical name can also appear on both sides of a self-join.
        check(text({"tmp_1"}, "SELECT a.v AS av, b.v AS bv FROM " + b0 + " AS a JOIN " + b0 + " AS b ON a.id = b.id"),
            "[[11u;11u]]", {"tmp_1"});
        // An index of a bound table is maintained by writes.
        write(text({"tmp_101"}, "UPDATE " + b0 + " SET v = 31ul WHERE id = 1ul"));
        check(text({"tmp_101"}, "INSERT INTO " + b0 + " (id, v) VALUES (2ul, 32ul); "
            "SELECT v FROM `/Root/_temp/tmp_101` VIEW by_v WHERE v = 32ul"), "[[32u]]", {"tmp_101", "tmp_101/by_v/indexImplTable"});
        check(text({"tmp_101"}, "SELECT id, v FROM " + b0 + " VIEW by_v ORDER BY v"), "[[1u;31u];[2u;32u]]", {"tmp_101/by_v/indexImplTable"});
        // The unique index must enforce the updated value.
        const auto conflict = session.ExecuteQuery(text({"tmp_101"}, "INSERT INTO " + b0 + " (id, v) VALUES (3ul, 31ul)"), tx).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        write(text({"tmp_101"}, "DELETE FROM " + b0 + " WHERE id = 2ul"));
        // Reads must observe earlier writes through any name of the same physical table.
        check(text({"tmp_1"}, "UPSERT INTO " + b0 + " (id, v) VALUES (1ul, 12ul); SELECT v FROM `/Root/_temp/tmp_1`"),
            "[[12u]]", {"tmp_1"});
        check(text({"tmp_1", "tmp_1"}, "UPSERT INTO " + b0 + " (id, v) VALUES (1ul, 13ul); SELECT v FROM " + b1),
            "[[13u]]", {"tmp_1"});
        check(text({"tmp_1"}, "UPSERT INTO `/Root/_temp/tmp_1` (id, v) VALUES (1ul, 12ul); SELECT v FROM " + b0),
            "[[12u]]", {"tmp_1"});
        check(text({"tmp_101"}, "SELECT id FROM " + b0), "[[1u]]", {"tmp_101"});
        // Both the literal and the explicit output alias belong to the user.
        const auto literal = session.ExecuteQuery(text({"tmp_2"},
            "SELECT '__ydb_bind/0' AS `tag=__ydb_bind/0` FROM " + b0 + " AS t"), tx).GetValueSync();
        UNIT_ASSERT_C(literal.IsSuccess(), literal.GetIssues().ToString());
        const auto result = literal.GetResultSet(0);
        CompareYsonUnordered(R"([["__ydb_bind/0"]])", FormatResultSetYson(result));
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumnsMeta().at(0).Name, "tag=__ydb_bind/0");
        // Only the legacy translator needs AllowDotInAlias. YqlSelect accepts a quoted alias directly.
        const TString aliasQuery = TStringBuilder() << (NewRbo ? "" : "PRAGMA AllowDotInAlias; ")
            << "SELECT v AS `__ydb_bind/0.v` FROM " << b0;
        for (const auto* name : {"tmp_1", "tmp_2"}) {
            const auto alias = session.ExecuteQuery(text({name}, aliasQuery),
                tx, NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(alias.IsSuccess(), alias.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(alias.GetStats()->GetCompilation()->IsFromCache(), TStringBuf(name) == "tmp_2");
            UNIT_ASSERT_VALUES_EQUAL(alias.GetResultSet(0).GetColumnsMeta().at(0).Name, "__ydb_bind/0.v");
        }
        // Implicit qualifiers also stay logical when a different physical table is bound.
        const auto counters = kikimr.GetTestServer().GetRuntime()->GetAppData().Counters->FindSubgroup("counters", "ydb");
        const auto hits = counters->FindNamedCounter("name", "table.query.compilation.generic_plan_hits");
        UNIT_ASSERT(hits);
        auto checkQualified = [&](const char* right, const char* expected, ui64 expectedHits) {
            const auto sql = text({"tmp_1", right}, TStringBuilder() << "SELECT " << b0 << ".v, " << b1
                << ".v FROM " << b0 << " JOIN " << b1 << " ON " << b0 << ".id = " << b1 << ".id");
            const auto before = hits->Val();
            const auto joined = session.ExecuteQuery(sql, tx).GetValueSync();
            UNIT_ASSERT_C(joined.IsSuccess(), joined.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(hits->Val() - before, expectedHits, sql);
            const auto rows = joined.GetResultSet(0);
            CompareYsonUnordered(expected, FormatResultSetYson(rows), sql);
            const auto& columns = rows.GetColumnsMeta();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(columns[0].Name, "__ydb_bind/0.v");
            UNIT_ASSERT_VALUES_EQUAL(columns[1].Name, "__ydb_bind/1.v");
        };
        checkQualified("tmp_2", "[[12u;22u]]", 0);
        checkQualified(poolC, "[[12u;33u]]", 1);
        // Send DDL separately from queries with bindings, even when it uses a physical path.
        auto scheme = [&](const TString& sql) {
            const auto result = session.ExecuteQuery(prelude + sql, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `_temp/tmp_9` (id Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (id))");
        write(text({"tmp_9"}, "UPSERT INTO " + b0 + " (id, v) VALUES (1ul, 99ul)"));
        check(text({"tmp_9"}, "SELECT t.v FROM " + b0 + " AS t"), "[[99u]]", {"tmp_9"});
        auto rejectScheme = [&](const TString& sql) {
            const auto rejected = session.ExecuteQuery(text({"tmp_9"}, sql), NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(!rejected.IsSuccess(), sql);
            UNIT_ASSERT_STRING_CONTAINS_C(rejected.GetIssues().ToString(), "not supported with PRAGMA ydb.TableBindings", sql);
        };
        // A scheme request can execute directly, without going through a prepared query.
        const auto direct = schema.ExecuteSchemeQuery(BindTables({"/Root/_temp/tmp_9"}) +
            "ALTER TABLE `/Root/_temp/tmp_9` ADD COLUMN extra Uint64").GetValueSync();
        UNIT_ASSERT(!direct.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(direct.GetIssues().ToString(), "not supported with PRAGMA ydb.TableBindings");

        UNIT_ASSERT(kikimr.GetSchemeClient().MakeDirectory("/Root/__ydb_bind").GetValueSync().IsSuccess());
        // A logical target can fail name resolution before reaching the DDL check.
        const auto create = session.ExecuteQuery(text({"tmp_9"}, "CREATE TABLE " + b0 + " (id Uint64 NOT NULL, PRIMARY KEY (id))"),
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(!create.IsSuccess());
        rejectScheme("CREATE TABLE `_temp/new_table` (id Uint64 NOT NULL, PRIMARY KEY (id))");
        rejectScheme("ALTER TABLE `/Root/_temp/tmp_9` RENAME TO `/Root/__ydb_bind/0`");
        // Even when a real table exists at the logical path, neither table may be affected.
        scheme("CREATE TABLE `/Root/__ydb_bind/0` (id Uint64 NOT NULL, PRIMARY KEY (id))");
        write("UPSERT INTO `/Root/__ydb_bind/0` (id) VALUES (42ul)");
        {
            NScripting::TScriptingClient scripting(kikimr.GetDriver());
            const auto script = BindTables({"/Root/_temp/tmp_9"}) + "DELETE FROM " + b0 + " WHERE id > 0ul;";
            auto checkRejected = [](const NYdb::TStatus& status) {
                UNIT_ASSERT(!status.IsSuccess());
                UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "TableBindings is not supported in YQL scripts");
            };
            checkRejected(scripting.ExecuteYqlScript(script).GetValueSync());
            auto stream = scripting.StreamExecuteYqlScript(script).GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
            checkRejected(stream.ReadNext().GetValueSync());
        }
        rejectScheme("SHOW CREATE TABLE `/Root/__ydb_bind/0`");
        rejectScheme("DROP TABLE `/Root/__ydb_bind/0`");
        rejectScheme("TRUNCATE TABLE `/Root/__ydb_bind/0`");
        rejectScheme("PRAGMA ydb.EnableUnsafeTruncateTable = 'true'; TRUNCATE TABLE `/Root/__ydb_bind/0` WITH (unsafe = true)");
        rejectScheme("ANALYZE `/Root/_temp/tmp_9`");
        rejectScheme("CHECKSUM TABLE `__ydb_bind/0` WITH (PUBLISH_TO_CHANGEFEEDS = ('feed'))");
        const auto intact = session.ExecuteQuery("SELECT id FROM `/Root/__ydb_bind/0`", tx).GetValueSync();
        UNIT_ASSERT_C(intact.IsSuccess(), intact.GetIssues().ToString());
        CompareYsonUnordered("[[42u]]", FormatResultSetYson(intact.GetResultSet(0)));
        check(text({"tmp_9"}, "SELECT t.v FROM " + b0 + " AS t"), "[[99u]]", {"tmp_9"});
        UNIT_ASSERT(kikimr.GetSchemeClient().DescribePath("/Root/_temp/tmp_9").GetValueSync().IsSuccess());
        scheme("DROP TABLE `_temp/tmp_9`");
        UNIT_ASSERT(!kikimr.GetSchemeClient().DescribePath("/Root/_temp/tmp_9").GetValueSync().IsSuccess());

        // EXPLAIN names the physical tables and never a logical one.
        const auto explained = session.ExecuteQuery(text({"tmp_1", "tmp_2"}, "SELECT a.v FROM " + b0 + " AS a JOIN " + b1 + " AS b ON a.id = b.id"),
            NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetPlan());
        const TString plan = *explained.GetStats()->GetPlan();
        NJson::TJsonValue json;
        NJson::ReadJsonTree(plan, &json, true);
        const THashSet<TString> expectedPaths{"/Root/_temp/tmp_1", "/Root/_temp/tmp_2"};
        UNIT_ASSERT_VALUES_EQUAL_C(GetExplainTablePaths(json), expectedPaths, plan);
        UNIT_ASSERT_C(plan.find("__ydb_bind") == std::string::npos, plan);

        // A binding to a missing table fails on the physical path.
        const auto missing = session.ExecuteQuery(text({"tmp_404"}, "SELECT v FROM " + b0), tx).GetValueSync();
        UNIT_ASSERT(!missing.IsSuccess());
        UNIT_ASSERT_C(TString(missing.GetIssues().ToString()).Contains("tmp_404"), missing.GetIssues().ToString());

        scheme("CREATE TEMP TABLE `/Root/session_t` (id Uint64 NOT NULL, PRIMARY KEY (id))");
        const auto temp = session.ExecuteQuery(BindTables({"/Root/session_t"}) + "SELECT id FROM " + b0, tx).GetValueSync();
        UNIT_ASSERT(!temp.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(temp.GetIssues().ToString(), "Cannot bind a session temporary table");
    }

    Y_UNIT_TEST_TWIN(QueryCacheTtl, CompileCacheV2) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetCompileQueryCacheTTLSec(2);
        appConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);

        TKikimrRunner kikimr(appConfig);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT * FROM `/Root/Test`;
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        TExecDataQuerySettings execSettings;
        execSettings.KeepInQueryCache(true);
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        auto result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);

        result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), true);

        execSettings.KeepInQueryCache(false);

        auto delay = TDuration::Seconds(appConfig.GetTableServiceConfig().GetCompileQueryCacheTTLSec());
        for (int i = 0; i < 10; ++i) {
            Sleep(delay);

            result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            if (!stats.compilation().from_cache())
                break;
        }

        result = session.ExecuteDataQuery(query, txControl, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL(stats.compilation().from_cache(), false);
    }

    Y_UNIT_TEST_TWIN(QueryCacheInvalidate, CompileCacheV2) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(appConfig);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT * FROM `/Root/Test`;
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        auto result = session.ExecuteDataQuery(query, txControl, TExecDataQuerySettings().KeepInQueryCache(true))
            .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto dataQuery = result.GetQuery();
        UNIT_ASSERT(dataQuery);

        auto alterResult = session.AlterTable("/Root/Test", TAlterTableSettings().AppendDropColumns("Comment"))
            .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::SUCCESS, alterResult.GetIssues().ToString());

        result = dataQuery->Execute(txControl).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        result = session.ExecuteDataQuery(query, txControl).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(counters.RecompileRequestGet()->Val(), 1);
    }

    Y_UNIT_TEST(ExecuteDataQueryCollectMeta) {
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            UNIT_ASSERT(session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/TestTable` (
                    Key Uint64,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )").GetValueSync().IsSuccess());
        }

        {
            const TString query(Q1_(R"(
                SELECT * FROM `/Root/TestTable`;
            )"));

            {
                auto settings = TExecDataQuerySettings();
                settings.CollectQueryStats(ECollectQueryStatsMode::Full);

                auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();

                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString().c_str());

                auto stats = result.GetStats();
                UNIT_ASSERT(stats.has_value());

                UNIT_ASSERT_C(stats->GetMeta().has_value(), "Query result meta is empty");

                TStringStream in;
                in << stats->GetMeta().value();
                NJson::TJsonValue value;
                ReadJsonTree(&in, &value);

                UNIT_ASSERT_C(value.IsMap(), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_id"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("version"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_parameter_types"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("table_metadata"), "Incorrect Meta");
                UNIT_ASSERT_C(value["table_metadata"].IsArray(), "Incorrect Meta: table_metadata type should be an array");
                UNIT_ASSERT_C(value.Has("created_at"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_syntax"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_database"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_cluster"), "Incorrect Meta");
                UNIT_ASSERT_C(!value.Has("query_plan"), "Incorrect Meta");
                UNIT_ASSERT_C(value.Has("query_type"), "Incorrect Meta");
            }

            {
                auto settings = TExecDataQuerySettings();
                settings.CollectQueryStats(ECollectQueryStatsMode::Basic);

                auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();

                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString().c_str());

                auto stats = result.GetStats();
                UNIT_ASSERT(stats.has_value());

                UNIT_ASSERT_C(!stats->GetMeta().has_value(),  "Query result meta should be empty, but it's not");
            }
        }
    }

    Y_UNIT_TEST(QueryCachePermissionsLoss) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const auto setPermissions = [&](const std::set<TString>& permissions) {
            const TVector<TString> allPermissions = {
                "describe_schema",
                "select_row",
                "update_row",
                "erase_row",
            };

            std::vector<std::string> grantPermissions;
            std::vector<std::string> revokePermissions;

            for (const auto& permission : allPermissions) {
                if (permissions.contains(permission)) {
                    grantPermissions.push_back("ydb.deprecated." + permission);
                } else {
                    revokePermissions.push_back("ydb.deprecated." + permission);
                }
            }

            auto permissionsSettings =
                NYdb::NScheme::TModifyPermissionsSettings()
                .AddGrantPermissions(NYdb::NScheme::TPermissions("user0@builtin", grantPermissions))
                .AddRevokePermissions(NYdb::NScheme::TPermissions("user0@builtin", revokePermissions));

            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root/Test", permissionsSettings).ExtractValueSync();
            AssertSuccessResult(result);
        };

        const auto check = [&](
                const auto& query,
                const std::optional<NYdb::TParams>& params,
                const NYdb::EStatus expectedStatus,
                const std::optional<TString> expectedIssue = std::nullopt) {
            auto driverConfig = TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("user0@builtin");
            auto driver = TDriver(driverConfig);
            auto db = NYdb::NTable::TTableClient(driver);

            auto session = db.CreateSession().GetValueSync().GetSession();
            const auto result = params
                ? session.ExecuteDataQuery(std::string{query}, TTxControl::BeginTx().CommitTx(), *params).ExtractValueSync()
                : session.ExecuteDataQuery(std::string{query}, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToString());
            if (expectedIssue) {
                UNIT_ASSERT_C(result.GetIssues().ToString().contains(*expectedIssue), result.GetIssues().ToString());
            }
        };

        const auto select_query = Q_(R"(
            SELECT * FROM `/Root/Test`
        )");

        const auto params = db.GetParamsBuilder()
            .AddParam("$rows")
                .BeginList()
                .AddListItem()
                    .BeginStruct()
                        .AddMember("In_Group").OptionalUint32(42)
                        .AddMember("In_Name").OptionalString("test_name")
                        .AddMember("In_Amount").OptionalUint64(4242)
                    .EndStruct()
                .EndList()
                .Build()
            .Build();

        const auto insert_query = Q_(R"(
            DECLARE $rows AS List<Struct<
                In_Group : Uint32?,
                In_Name : String?,
                In_Amount : Uint64?
            >>;

            INSERT INTO `/Root/Test`
            SELECT
                In_Group AS Group,
                In_Name AS Name,
                In_Amount AS Amount
            FROM AS_TABLE($rows)
        )");

        const auto delete_query = Q_(R"(
            DECLARE $rows AS List<Struct<
                In_Group : Uint32?,
                In_Name : String?,
                In_Amount : Uint64?
            >>;

            DELETE FROM `/Root/Test`
            ON SELECT
                In_Group AS Group,
                In_Name AS Name,
                In_Amount AS Amount
            FROM AS_TABLE($rows)
        )");

        setPermissions({"describe_schema", "select_row", "update_row", "erase_row"});
        check(select_query, std::nullopt, EStatus::SUCCESS);
        check(insert_query, params, EStatus::SUCCESS);
        check(delete_query, params, EStatus::SUCCESS);

        setPermissions({"describe_schema", "select_row"});
        check(select_query, std::nullopt, EStatus::SUCCESS);
        check(insert_query, params, EStatus::ABORTED, "AccessDenied");
        check(delete_query, params, EStatus::ABORTED, "AccessDenied");

        setPermissions({"describe_schema"});
        check(select_query, std::nullopt, EStatus::ABORTED, "AccessDenied");
        check(insert_query, params, EStatus::ABORTED, "AccessDenied");
        check(delete_query, params, EStatus::ABORTED, "AccessDenied");

        setPermissions({});
        check(select_query, std::nullopt, EStatus::SCHEME_ERROR);
        check(insert_query, params, EStatus::SCHEME_ERROR);
        check(delete_query, params, EStatus::SCHEME_ERROR);

        setPermissions({"select_row", "update_row", "erase_row"});
        check(select_query, std::nullopt, EStatus::SCHEME_ERROR);
        check(insert_query, params, EStatus::SCHEME_ERROR);
        check(delete_query, params, EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(QueryTimeout) {
        TKikimrRunner kikimr{ TKikimrSettings() };

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT * FROM `/Root/TwoShard`;
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        NDataShard::gSkipReadIteratorResultFailPoint.Enable(-1);
        Y_DEFER {
            NDataShard::gSkipReadIteratorResultFailPoint.Disable();
        };

        auto result = session.ExecuteDataQuery(
            query,
            txControl,
            TExecDataQuerySettings()
                .OperationTimeout(TDuration::MilliSeconds(50))
        ).ExtractValueSync();

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::TIMEOUT);

        NDataShard::gSkipReadIteratorResultFailPoint.Disable();

        const TInstant start = TInstant::Now();
        // Check session is ready or busy, but eventualy must be ready
        while (true) {
            result = session.ExecuteDataQuery(query, txControl).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == EStatus::SUCCESS || result.GetStatus() == EStatus::SESSION_BUSY, result.GetIssues().ToString());
            if (result.GetStatus() == EStatus::SUCCESS) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() - start < TDuration::Seconds(30), "Unable to cancel processing after timeout status");
            // Do not fire too much CPU
            Sleep(TDuration::MilliSeconds(10));
        }
    }

    Y_UNIT_TEST(QueryClientTimeout) {
        TKikimrSettings serverSettings;
        TKikimrRunner kikimr(serverSettings);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::GRPC_SERVER, NActors::NLog::PRI_DEBUG);

        auto query = Q_(R"(
            SELECT * FROM `/Root/TwoShard`;
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        NDataShard::gSkipReadIteratorResultFailPoint.Enable(-1);
        Y_DEFER {
            NDataShard::gSkipReadIteratorResultFailPoint.Disable();
        };

        auto result = session.ExecuteDataQuery(
            query,
            txControl,
            TExecDataQuerySettings()
                .UseClientTimeoutForOperation(false)
                .ClientTimeout(TDuration::Seconds(3))
        ).ExtractValueSync();

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::CLIENT_DEADLINE_EXCEEDED);

        NDataShard::gSkipReadIteratorResultFailPoint.Disable();

        CheckStatusAfterTimeout(session, query, txControl);
    }

    Y_UNIT_TEST(QueryClientTimeoutPrecompiled) {
        TKikimrSettings serverSettings;
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::GRPC_SERVER, NActors::NLog::PRI_DEBUG);

        auto query = Q_(R"(
            SELECT * FROM `/Root/TwoShard`;
        )");

        auto prepareResult = session.PrepareDataQuery(
            query
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL(prepareResult.GetStatus(), EStatus::SUCCESS);

        auto txControl = TTxControl::BeginTx().CommitTx();

        NDataShard::gSkipReadIteratorResultFailPoint.Enable(-1);
        Y_DEFER {
            NDataShard::gSkipReadIteratorResultFailPoint.Disable();
        };

        auto result = prepareResult.GetQuery().Execute(
            txControl,
            TExecDataQuerySettings()
                .UseClientTimeoutForOperation(false)
                .ClientTimeout(TDuration::Seconds(3))
        ).ExtractValueSync();

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::CLIENT_DEADLINE_EXCEEDED);

        NDataShard::gSkipReadIteratorResultFailPoint.Disable();

        CheckStatusAfterTimeout(session, query, txControl);
    }

    Y_UNIT_TEST(QueryCancelWrite) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES
                (4, "Four"),
                (4000000000u, "BigZero");
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        NDataShard::gCancelTxFailPoint.Enable(-1, -1, 0);

        auto result = session.ExecuteDataQuery(
            query,
            txControl
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NDataShard::gCancelTxFailPoint.Disable();
    }

    Y_UNIT_TEST(QueryCancelWriteImmediate) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES
                (4, "Four");
        )");

        auto txControl = TTxControl::BeginTx().CommitTx();

        NDataShard::gCancelTxFailPoint.Enable(-1, -1, 0);

        auto result = session.ExecuteDataQuery(
            query,
            txControl
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NDataShard::gCancelTxFailPoint.Disable();
    }

    Y_UNIT_TEST(QuerySkipHasNoColumns) {
        return; // https://github.com/ydb-platform/ydb/issues/22493

        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        UNIT_ASSERT(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Tmp` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )").GetValueSync().IsSuccess());

        auto explainResult = session.ExplainDataQuery(Q_(R"(
            SELECT
                1 as c1
            FROM
                `/Root/Tmp` t1
            LIMIT 1, 1
        )")).ExtractValueSync();

        Cerr << explainResult.GetAst() << Endl;

        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT
                1 as c1
            FROM
                `/Root/Tmp` t1
            LIMIT 1, 1
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto replaceQuery = Q1_(R"(
            DECLARE $rows AS
                List<Struct<
                    Key: Uint64?,
                    Value: String?
                >>;

            REPLACE INTO `/Root/Tmp`
            SELECT * FROM AS_TABLE($rows);
        )");

        const ui32 RowsCount = 100;

        {
            auto paramsBuilder = session.GetParamsBuilder();
            auto& rowsParam = paramsBuilder.AddParam("$rows");

            rowsParam.BeginList();
            for (ui32 i = 0; i < RowsCount; ++i) {
                rowsParam.AddListItem()
                    .BeginStruct()
                    .AddMember("Key")
                        .OptionalUint64(i)
                    .AddMember("Value")
                        .OptionalString(ToString(i))
                    .EndStruct();
            }
            rowsParam.EndList();
            rowsParam.Build();

            auto result = session.ExecuteDataQuery(replaceQuery, TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = session.ExecuteDataQuery(Q_(R"(
                SELECT
                    1 as c1
                FROM
                    `/Root/Tmp` t1
                LIMIT 1, 100;
            )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            Cerr << result.GetResultSet(0).RowsCount() << Endl;
            UNIT_ASSERT(result.GetResultSet(0).RowsCount() == 99);
        }
    }

    Y_UNIT_TEST(QueryResultsTruncated) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        UNIT_ASSERT(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Tmp` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )").GetValueSync().IsSuccess());

        const ui32 RowsCount = 1000;

        auto replaceQuery = Q1_(R"(
            DECLARE $rows AS
                List<Struct<
                    Key: Uint64?,
                    Value: String?
                >>;

            REPLACE INTO `/Root/Tmp`
            SELECT * FROM AS_TABLE($rows);
        )");

        {
            auto paramsBuilder = session.GetParamsBuilder();
            auto& rowsParam = paramsBuilder.AddParam("$rows");

            rowsParam.BeginList();
            for (ui32 i = 0; i < RowsCount; ++i) {
                rowsParam.AddListItem()
                    .BeginStruct()
                    .AddMember("Key")
                        .OptionalUint64(i)
                    .AddMember("Value")
                        .OptionalString(ToString(i))
                    .EndStruct();
            }
            rowsParam.EndList();
            rowsParam.Build();

            auto result = session.ExecuteDataQuery(replaceQuery, TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/Tmp`;
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(!result.GetResultSet(0).Truncated());
        UNIT_ASSERT(result.GetResultSet(0).RowsCount() == RowsCount);

        {
            auto paramsBuilder = session.GetParamsBuilder();
            auto& rowsParam = paramsBuilder.AddParam("$rows");

            rowsParam.BeginList();
            rowsParam.AddListItem()
                .BeginStruct()
                .AddMember("Key")
                    .OptionalUint64(RowsCount)
                .AddMember("Value")
                    .OptionalString(ToString(RowsCount))
                .EndStruct();
            rowsParam.EndList();
            rowsParam.Build();

            auto result = session.ExecuteDataQuery(replaceQuery, TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/Tmp`;
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetResultSet(0).Truncated());
        UNIT_ASSERT(result.GetResultSet(0).RowsCount() == RowsCount);

         {
            auto paramsBuilder = session.GetParamsBuilder();
            auto& rowsParam = paramsBuilder.AddParam("$rows");

            rowsParam.BeginList();
            rowsParam.AddListItem()
                .BeginStruct()
                .AddMember("Key")
                    .OptionalUint64(RowsCount + 1)
                .AddMember("Value")
                    .OptionalString(ToString(RowsCount + 1))
                .EndStruct();
            rowsParam.EndList();
            rowsParam.Build();

            auto result = session.ExecuteDataQuery(replaceQuery, TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/Tmp`;
        )"), TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetResultSet(0).Truncated());
        UNIT_ASSERT(result.GetResultSet(0).RowsCount() == RowsCount);

        auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());

        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).name(), "/Root/Tmp");
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).reads().rows(), 1001);
    }

    Y_UNIT_TEST(YqlSyntaxV0Rejected) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            --!syntax_v0
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT(!result.IsSuccess());

        result = session.ExecuteDataQuery(R"(
            --!syntax_v1
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
    }

    Y_UNIT_TEST(LegacySqlVersionConfigIsIgnored) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetSqlVersion(0);
        appConfig.MutableTableServiceConfig()->SetEnforceSqlVersionV1(false);

        TKikimrRunner kikimr{TKikimrSettings(appConfig)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        result = session.ExecuteDataQuery(R"(
            SELECT * FROM [/Root/KeyValue] WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
    }

    Y_UNIT_TEST(YqlTableSample) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString query(Q_(R"(SELECT * FROM `/Root/Test` TABLESAMPLE SYSTEM(1.0);)"));
        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::UNSUPPORTED);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_UNSUPPORTED, [](const auto& issue) {
            return issue.GetMessage().contains("ATOM evaluation is not supported in YDB queries.");
        }));
    }

    Y_UNIT_TEST(QueryExplain) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            SELECT * FROM `/Root/Test` WHERE Group = 1 AND Name > "Name";
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        Cerr << "AST:" << Endl << result.GetAst() << Endl;
        Cerr << "Plan:" << Endl << result.GetPlan() << Endl;

        auto astRes = NYql::ParseAst(result.GetAst());
        UNIT_ASSERT(astRes.IsOk());
        NYql::TExprContext exprCtx;
        NYql::TExprNode::TPtr exprRoot;
        UNIT_ASSERT(CompileExpr(*astRes.Root, exprRoot, exprCtx, nullptr, nullptr));

        UNIT_ASSERT(NJson::ValidateJson(result.GetPlan()));
    }

    Y_UNIT_TEST(RewriteIfPresentToMap) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        const TString query = Q_(R"(
                declare $key as Uint64;
                declare $text as String;
                declare $data as Int32;

                update `/Root/EightShard`
                set Text = $text, Data = $data
                where Length(Text) != 7 and Data = $data and Key = $key;

                upsert into `/Root/EightShard` (Key, Text, Data) values
                    ($key, $text || "_10", $data + 100);
            )");

        auto params = TParamsBuilder()
                .AddParam("$key").Uint64(1).Build()
                .AddParam("$text").String("foo").Build()
                .AddParam("$data").Int32(100).Build()
                .Build();

        auto prepareResult = session.PrepareDataQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());

        auto result = prepareResult.GetQuery().Execute(TTxControl::BeginTx().CommitTx(), params).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    Y_UNIT_TEST(Pure) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto query = Q_(R"(
                SELECT 1 + 1;
            )");

            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[2]])",
                FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto query = Q_(R"(
                SELECT Int8("-1");
            )");

            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[-1]])",
                FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto query = Q_(R"(
                SELECT Int8("-1") + Int8("-1");
            )");

            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[-2]])",
                FormatResultSetYson(result.GetResultSet(0)));
        }

    }

    Y_UNIT_TEST(Now) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT YQL::Now(), YQL::Now();
        )");

        const ui32 QueriesCount = 5;

        TSet<ui64> timestamps;
        for (ui32 i = 0; i < QueriesCount; ++i) {
            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());

            auto value = parser.ColumnParser(0).GetUint64();
            UNIT_ASSERT(value == parser.ColumnParser(1).GetUint64());
            timestamps.insert(value);
        }

        UNIT_ASSERT_VALUES_EQUAL(timestamps.size(), QueriesCount);

        timestamps.clear();
        for (ui32 i = 0; i < QueriesCount; ++i) {
            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx(),
                TExecDataQuerySettings().KeepInQueryCache(true)
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());

            auto value = parser.ColumnParser(0).GetUint64();
            UNIT_ASSERT(value == parser.ColumnParser(1).GetUint64());
            timestamps.insert(value);
        }

        UNIT_ASSERT_VALUES_EQUAL(timestamps.size(), QueriesCount);
    }

    Y_UNIT_TEST(RandomNumber) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT YQL::RandomNumber(), YQL::RandomNumber(), RandomNumber(1);
        )");

        auto result = session.ExecuteDataQuery(
            query,
            TTxControl::BeginTx().CommitTx()
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());

        auto value = parser.ColumnParser(0).GetUint64();
        UNIT_ASSERT(value == parser.ColumnParser(1).GetUint64());
        UNIT_ASSERT(value != parser.ColumnParser(2).GetUint64());
    }

    Y_UNIT_TEST(RandomUuid) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            SELECT CAST(YQL::RandomUuid() AS Utf8), CAST(YQL::RandomUuid() AS Utf8);
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());

        auto value = parser.ColumnParser(0).GetUtf8();
        UNIT_ASSERT(value == parser.ColumnParser(1).GetUtf8());
    }

    Y_UNIT_TEST(CurrentUtcTimestamp) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto query = Q_(R"(
            SELECT YQL::CurrentUtcTimestamp(), YQL::CurrentUtcTimestamp();
        )");

        TInstant timestamp;

        {
            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx(),
                TExecDataQuerySettings().KeepInQueryCache(true)
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());

            timestamp = parser.ColumnParser(0).GetTimestamp();
            UNIT_ASSERT(timestamp == parser.ColumnParser(1).GetTimestamp());
        }

        {
            auto result = session.ExecuteDataQuery(
                query,
                TTxControl::BeginTx().CommitTx(),
                TExecDataQuerySettings().KeepInQueryCache(true)
            ).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());

            auto value = parser.ColumnParser(0).GetTimestamp();
            UNIT_ASSERT(value == parser.ColumnParser(1).GetTimestamp());
            UNIT_ASSERT(timestamp != value);
        }
    }

    Y_UNIT_TEST(QueryStats) {
        TKikimrSettings serverSettings;
        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.CollectQueryStats(ECollectQueryStatsMode::Basic);

        auto result = session.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/EightShard`
            SELECT
                Key,
                Value1 AS Text,
                Value2 AS Data
            FROM `/Root/TwoShard`
            WHERE Key < 10;
        )"), TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());

        TString statsStr;
        NProtoBuf::TextFormat::PrintToString(stats, &statsStr);
        Cerr << statsStr << Endl;

        uint64_t totalCpuTimeUs = 0;

        UNIT_ASSERT(stats.process_cpu_time_us() > 0);
        UNIT_ASSERT(stats.total_cpu_time_us() > 0);
        UNIT_ASSERT(stats.total_duration_us() > 0);
        totalCpuTimeUs += stats.process_cpu_time_us();

        UNIT_ASSERT(stats.has_compilation());
        auto& compile = stats.compilation();
        UNIT_ASSERT_VALUES_EQUAL(compile.from_cache(), false);
        UNIT_ASSERT(compile.duration_us() > 0);
        UNIT_ASSERT(compile.cpu_time_us() > 0);
        totalCpuTimeUs += compile.cpu_time_us();

        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases().size(), 1);

        auto& phase0 = stats.query_phases(0);
        UNIT_ASSERT(phase0.duration_us() > 0);
        UNIT_ASSERT(phase0.cpu_time_us() > 0);
        totalCpuTimeUs += phase0.cpu_time_us();
        UNIT_ASSERT_VALUES_EQUAL(phase0.table_access().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(phase0.table_access(0).name(), "/Root/EightShard");
        UNIT_ASSERT(!phase0.table_access(0).has_reads());
        UNIT_ASSERT_VALUES_EQUAL(phase0.table_access(0).updates().rows(), 3);
        UNIT_ASSERT_VALUES_EQUAL(phase0.table_access(1).reads().rows(), 3);
        UNIT_ASSERT(phase0.table_access(0).updates().bytes() > 0);
        UNIT_ASSERT(phase0.table_access(1).reads().bytes() > 0);
        UNIT_ASSERT(!phase0.table_access(0).has_deletes());

        UNIT_ASSERT_VALUES_EQUAL(stats.total_cpu_time_us(), totalCpuTimeUs);
    }

    Y_UNIT_TEST(RowsLimit) {
        auto setting = NKikimrKqp::TKqpSetting();
        setting.SetName("_ResultRowsLimit");
        setting.SetValue("5");

        TKikimrRunner kikimr({setting});
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/EightShard` WHERE Text = "Value2";
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(result.GetResultSet(0).Truncated());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 5);
    }

    Y_UNIT_TEST(RowsLimitServiceOverride) {
        auto setting = NKikimrKqp::TKqpSetting();
        setting.SetName("_ResultRowsLimit");
        setting.SetValue("5");

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->MutableQueryLimits()->SetResultRowsLimit(6);

        TKikimrRunner kikimr(appConfig, {setting});
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/EightShard` WHERE Text = "Value2";
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(result.GetResultSet(0).Truncated());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 6);
    }

    Y_UNIT_TEST(GenericQueryNoRowsLimit) {
        auto setting = NKikimrKqp::TKqpSetting();
        setting.SetName("_ResultRowsLimit");
        setting.SetValue("5");

        TKikimrRunner kikimr({setting});
        auto db = kikimr.GetQueryClient();

        auto result = db.ExecuteQuery(Q_(R"(
            SELECT * FROM `/Root/EightShard` WHERE Text = "Value2";
        )"), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT(!result.GetResultSet(0).Truncated());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 8);
    }

    Y_UNIT_TEST(GenericQueryNoRowsLimitLotsOfRows) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetQueryClient();

        CreateLargeTable(kikimr, 1000, 10, 10, 5000, 10);

        auto result = db.ExecuteQuery(Q_(R"(
            SELECT * FROM `/Root/LargeTable`;
        )"), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(!result.GetResultSet(0).Truncated());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 10000);

        result = db.ExecuteQuery(Q_(R"(
            SELECT * FROM `/Root/LargeTable` LIMIT 5000;
        )"), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(!result.GetResultSet(0).Truncated());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 5000);
    }

    Y_UNIT_TEST(NoEvaluate) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto result = session.ExecuteDataQuery(Q_(R"(
                DEFINE ACTION $hello() AS
                    SELECT "Hello!";
                END DEFINE;

                EVALUATE IF true
                    DO $hello()
            )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
            UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_UNSUPPORTED, [](const auto& issue) {
                return issue.GetMessage().contains("EVALUATE IF is not supported in YDB queries.");
            }));
        }

        {
            auto result = session.ExecuteDataQuery(Q1_(R"(
                EVALUATE FOR $i IN AsList(1, 2, 3) DO BEGIN
                    SELECT $i;
                END DO;
            )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
            UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_UNSUPPORTED, [](const auto& issue) {
                return issue.GetMessage().contains("EVALUATE is not supported in YDB queries.");
            }));
        }

        {
            auto params = db.GetParamsBuilder()
                    .AddParam("$table").String("StringValue").Build()
                    .AddParam("$login").String("LoginString").Build()
                    .AddParam("$email").String("Email@String").Build()
                    .AddParam("$id").Uint64(1).Build()
                    .Build();

            auto result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                DECLARE  $id  AS Uint64;
                DECLARE  $login AS String;
                DECLARE  $email AS String;

                SELECT $id, $login, $email;
            )", TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();

            CompareYson(
                    R"([[1u;"LoginString";"Email@String"]])",
                    FormatResultSetYson(result.GetResultSet(0))
            );

            result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                DECLARE  $table AS String;
                DECLARE  $id  AS Uint64;
                DECLARE  $login AS String;
                DECLARE  $email AS String;

                INSERT INTO $table ( id, login, email ) VALUES ($id, $login, $email );
            )", TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNSUPPORTED, result.GetIssues().ToString());
            UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_UNSUPPORTED, [](const auto& issue) {
                return issue.GetMessage().contains("ATOM evaluation is not supported in YDB queries.");
            }));
        }
    }

    Y_UNIT_TEST(UdfTerminate) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/KeyValue`
            WHERE TestUdfs::TestFilterTerminate(Cast(Key as Int64) ?? 0, 10)
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        if (result.GetStatus() == EStatus::GENERIC_ERROR) {
            UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::DEFAULT_ERROR, [](const auto& issue) {
                return issue.GetMessage().contains("Execution failed");
            }));
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::PRECONDITION_FAILED);
        }
    }

    Y_UNIT_TEST(UdfMemoryLimit) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // NOTE: 10MB is greater than default memory allocation for datashard tx.
        auto result = session.ExecuteDataQuery(Q_(R"(
            SELECT * FROM `/Root/KeyValue`
            WHERE Value < TestUdfs::RandString(10000000);
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        result.GetIssues().PrintTo(Cerr);
    }

    Y_UNIT_TEST(DdlInDataQuery) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q_(R"(
            CREATE TABLE `/Root/Tmp` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);

        const auto issueChecker = [](const auto& issue) {
            return issue.GetMessage().contains("can't be performed in data query");
        };

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_OPERATION, issueChecker));

        result = session.ExecuteDataQuery(Q_(R"(
            DROP TABLE `/Root/KeyValue`;
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_OPERATION, issueChecker));

        result = session.ExecuteDataQuery(Q_(R"(
            ALTER TABLE `/Root/KeyValue` DROP COLUMN Value;
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_OPERATION, issueChecker));
    }


    Y_UNIT_TEST(SelectWhereInSubquery) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            SELECT * FROM `/Root/KeyValue` WHERE Key IN (SELECT Key FROM `/Root/EightShard`);
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(SelectCountAsteriskFromVar) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            $count = SELECT COUNT(*) FROM `/Root/KeyValue`;
            SELECT * FROM $count;
            SELECT $count;
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(UpdateWhereInSubquery) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            UPDATE `/Root/KeyValue` SET Value = 'NewValue' WHERE Key IN (SELECT Key FROM `/Root/EightShard`);
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DeleteWhereInSubquery) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            DELETE FROM `/Root/KeyValue` WHERE Key IN (SELECT Key FROM `/Root/EightShard`);
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(TryToUpdateNonExistentColumn) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            UPDATE `/Root/KeyValue` SET NonExistentColumn = 'NewValue' WHERE Key = 1;
        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    }

    Y_UNIT_TEST(QueryFromSqs) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString user = "uuuuuuuuuuuuuuuuuuuuuuuu";
        TString queue = "qqqqqqqqqqqqqqqqqqqqqqqq";

        {
            const auto status = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/SQS/Test` (
                    Account String,
                    QueueName String,
                    Version Uint64,
                    PRIMARY KEY(Account, QueueName)
                )
            )").GetValueSync();
            UNIT_ASSERT(status.IsSuccess());

            auto replaceQuery = Q1_(R"(
                DECLARE $rows AS
                    List<Struct<
                        Account: String,
                        QueueName: String,
                        Version: Uint64
                    >>;

                REPLACE INTO `/Root/SQS/Test`
                SELECT * FROM AS_TABLE($rows);
            )");


            auto paramsBuilder = session.GetParamsBuilder();
            paramsBuilder
                .AddParam("$rows")
                .BeginList()
                .AddListItem()
                .BeginStruct()
                    .AddMember("Version")
                        .Uint64(0)
                    .AddMember("Account")
                        .String(user)
                    .AddMember("QueueName")
                        .String(queue)
                .EndStruct()
                .EndList()
                .Build();

            auto result = session.ExecuteDataQuery(replaceQuery, TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto query = Q_(R"(
                SELECT * FROM `/Root/SQS/Test`;
            )");
            NYdb::NTable::TExecDataQuerySettings execSettings;
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetResultSet(0).Truncated());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        }

        {
            auto query = "SELECT * FROM `/Root/SQS/Test` WHERE Account='" + user + "'";;
            NYdb::NTable::TExecDataQuerySettings execSettings;
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetResultSet(0).Truncated());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        }

        {
            auto query = "SELECT * FROM `/Root/SQS/Test` WHERE QueueName='" + queue + "'";;
            NYdb::NTable::TExecDataQuerySettings execSettings;
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetResultSet(0).Truncated());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        }

        {
            auto query = "SELECT * FROM `/Root/SQS/Test` WHERE Account='" + user + "' AND QueueName='" + queue + "'";;
            NYdb::NTable::TExecDataQuerySettings execSettings;
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetResultSet(0).Truncated());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        }
    }

    Y_UNIT_TEST(DictJoin) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        {
            const TString sql = R"(
                --!syntax_v1

                $lsource = SELECT 'test' AS ldata;
                $rsource = SELECT 'test' AS rdata;

                $left = SELECT ROW_NUMBER() OVER w AS r, ldata FROM $lsource WINDOW w AS ();
                $right = SELECT ROW_NUMBER() OVER w AS r, rdata FROM $rsource WINDOW w AS ();

                $result  = SELECT ldata, rdata FROM $left AS tl INNER JOIN $right AS tr ON tl.r = tr.r;

                SELECT * FROM $result;
            )";
            auto result = client.ExecuteQuery(
                sql,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

     Y_UNIT_TEST(OlapTemporary) {
        auto settings = TKikimrSettings().SetEnableTempTables(true).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto session1 = client.GetSession().GetValueSync().GetSession();
        {
            auto result = session1.ExecuteQuery(R"(
                CREATE TEMP TABLE `/Root/test/TestTable` (
                    Col1 Uint64 NOT NULL,
                    Col2 Int32,
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN);)",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto session2 = client.GetSession().GetValueSync().GetSession();
        {
            // Session2 can't use tmp table
            auto result = session2.ExecuteQuery(R"(
                SELECT * FROM `/Root/test/TestTable`;
                )",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(
                result.GetIssues().ToString().contains("does not exist or you do not have access permissions."),
                result.GetIssues().ToString());
        }

        {
            // Session1 can use tmp table
            auto result = session1.ExecuteQuery(R"(
                SELECT * FROM `/Root/test/TestTable`;
                )",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(OlapCreateAsSelect_Simple) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        const TString query = R"(
            CREATE TABLE `/Root/Source` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);
        )";

        auto client = kikimr.GetQueryClient();
        {
            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/Source` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination1` (
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT 1u As Col1, 1 As Col2;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2 FROM `/Root/Destination1`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;1]])");
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination2` (
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2 FROM `/Root/Destination2` ORDER BY Col1 ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;[1]];[10u;[10]];[100u;[100]]])");
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination3` (
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(prepareResult.IsSuccess());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2 FROM `/Root/Destination3` ORDER BY Col1 ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;[1]];[10u;[10]];[100u;[100]]])");
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination4` (
                    Col1,
                    Col2,
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS VALUES (1, 2), (3, 4);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(!prepareResult.IsSuccess());
            UNIT_ASSERT_C(
                prepareResult.GetIssues().ToString().contains("AS VALUES statement is not supported for CreateTableAs."),
                prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination5` (
                    Col1 Uint32 NOT NULL,
                    Col2 Uint64,
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS VALUES (1, 2), (3, 4);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(!prepareResult.IsSuccess());
            UNIT_ASSERT_C(
                prepareResult.GetIssues().ToString().contains("Column types are not supported for CREATE TABLE AS"),
                prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination6` (
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT(!prepareResult.IsSuccess());
            UNIT_ASSERT_C(
                prepareResult.GetIssues().ToString().contains("CTAS statement can be executed only in NoTx mode."),
                prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination7` (
                    Col3,
                    Col4,
                    PRIMARY KEY (Col3)
                )
                PARTITION BY HASH(Col3)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(!prepareResult.IsSuccess());
            UNIT_ASSERT_C(
                prepareResult.GetIssues().ToString().contains("CREATE TABLE AS with columns is not supported"),
                prepareResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(OltpCreateAsSelect_Simple) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true).SetAuthToken("user0@builtin");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        {
            auto driverConfig = TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("root@builtin");
            auto driver = TDriver(driverConfig);
            auto schemeClient = NYdb::NScheme::TSchemeClient(driver);

            NYdb::NScheme::TPermissions permissions("user0@builtin",
                {"ydb.generic.read", "ydb.generic.write"}
            );
            auto result = schemeClient.ModifyPermissions("/Root",
                NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(permissions)
            ).ExtractValueSync();
            AssertSuccessResult(result);
        }

        const TString query = R"(
            CREATE TABLE `/Root/Source` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            );
        )";

        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/Source` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination1` (
                    PRIMARY KEY (Col1)
                )
                AS SELECT Col2 As Col1, Col1 As Col2
                FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2 FROM `/Root/Destination1`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[1];1u];[[10];10u];[[100];100u]])");
        }
    }

    Y_UNIT_TEST(CreateTableAs_PragmaAndParamsAndNamedExprs) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        const TString query = R"(
            CREATE TABLE `/Root/test/Source` (
                Col1 Uint64 NOT NULL,
                Col2 Uint64 NOT NULL,
                PRIMARY KEY (Col1)
            );
        )";

        auto client = kikimr.GetQueryClient();
        {
            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/test/Source` (Col1, Col2) VALUES
                    (1u, 1u), (100u, 100u), (10u, 10u);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            TParamsBuilder params;
            params.AddParam("$param").Uint64(10).Build();

            auto result = client.ExecuteQuery(R"(
                PRAGMA TablePathPrefix("/Root/test");

                DECLARE $param AS Uint64;

                $data = SELECT
                    Col1 * $param AS Col1,
                    Col2 + $param AS Col2
                FROM `Source`;

                CREATE TABLE `Destination` (
                    PRIMARY KEY (Col1)
                )
                AS SELECT
                    Col2 As Col1,
                    Col1 As Col2
                FROM $data;
            )", NYdb::NQuery::TTxControl::NoTx(), params.Build()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2 FROM `/Root/test/Destination` ORDER BY Col1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[11u;10u];[20u;100u];[110u;1000u]])");
        }
    }

    Y_UNIT_TEST(OltpCreateAsSelect_Disable) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(false);
        TKikimrRunner kikimr(settings);

        const TString query = R"(
            CREATE TABLE `/Root/Source` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            );
        )";

        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/Source` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination1` (
                    PRIMARY KEY (Col1)
                )
                AS SELECT Col2 As Col1, Col1 As Col2
                FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
            UNIT_ASSERT_C(
                prepareResult.GetIssues().ToString().contains("Creating table with data is not supported."),
                prepareResult.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(OlapCreateAsSelect_Complex) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();

        {
            const TString query = R"(
                CREATE TABLE `/Root/Source1` (
                    Col1 Uint64 NOT NULL,
                    Col2 Int32,
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);
            )";

            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/Source1` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            const TString query = R"(
                CREATE TABLE `/Root/Source2` (
                    Col1 Uint64 NOT NULL,
                    Col2 String,
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);
            )";

            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/Source2` (Col1, Col2) VALUES
                    (1u, 'test1'), (100u, 'test2'), (10u, 'test3');
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination1` (
                    PRIMARY KEY (Col1)
                )
                PARTITION BY HASH(Col1)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT l.Col1 As Col1, l.Col2 As Col2, r.Col2 As Col3
                FROM `/Root/Source1` l JOIN `/Root/Source2` r
                ON l.Col1 = r.Col1
                WHERE l.Col1 != 10u;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2, Col3 FROM `/Root/Destination1` ORDER BY Col1 ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;[1];["test1"]];[100u;[100];["test2"]]])");
        }
    }

    Y_UNIT_TEST(OlapCreateAsSelect_JaffleShop) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/jaffle_shop/stg_customers` (
                    customer_id Int32 NOT NULL,
                    first_name Utf8,
                    last_name Utf8,
                    PRIMARY KEY (customer_id)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/jaffle_shop/stg_orders` (
                    order_id Int32 NOT NULL,
                    customer_id Int32,
                    order_date Date,
                    PRIMARY KEY (order_id)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/jaffle_shop/stg_payments` (
                    payment_id Int32 NOT NULL,
                    order_id Int32,
                    amount Int64,
                    PRIMARY KEY (payment_id)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/jaffle_shop/stg_customers` (customer_id, first_name, last_name) VALUES
                    (1, 'Alice', 'Anderson'),
                    (2, 'Bob', 'Brown'),
                    (3, 'Carol', 'Clark');
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/jaffle_shop/stg_orders` (order_id, customer_id, order_date) VALUES
                    (1, 1, Date("2024-01-15")),
                    (2, 1, Date("2024-03-20")),
                    (3, 2, Date("2024-02-10"));
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/jaffle_shop/stg_payments` (payment_id, order_id, amount) VALUES
                    (1, 1, 100),
                    (2, 2, 200),
                    (3, 3, 50);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE
                    `/Root/jaffle_shop/customers__dbt_tmp`
                (PRIMARY KEY (customer_id))

                WITH (
                    STORE = column)
                AS

                SELECT
                    customers.customer_id AS customer_id,
                    customers.first_name AS first_name,
                    customers.last_name AS last_name,
                    customer_orders.first_order AS first_order,
                    customer_orders.most_recent_order AS most_recent_order,
                    customer_orders.number_of_orders AS number_of_orders,
                    customer_payments.total_amount AS customer_lifetime_value

                FROM `/Root/jaffle_shop/stg_customers` AS customers

                LEFT JOIN (
                    SELECT
                        customer_id,

                        min(order_date) AS first_order,
                        max(order_date) AS most_recent_order,
                        count(order_id) AS number_of_orders
                    FROM `/Root/jaffle_shop/stg_orders`

                    GROUP BY customer_id
                ) AS customer_orders
                    ON customers.customer_id = customer_orders.customer_id

                LEFT JOIN (
                    SELECT
                        orders.customer_id AS customer_id,
                        sum(amount) AS total_amount

                    FROM `/Root/jaffle_shop/stg_payments` AS payments

                    LEFT JOIN `/Root/jaffle_shop/stg_orders` AS orders ON
                            payments.order_id = orders.order_id

                    GROUP BY orders.customer_id
                ) AS customer_payments
                    ON customers.customer_id = customer_payments.customer_id;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT customer_id, first_name, last_name, number_of_orders, customer_lifetime_value
                FROM `/Root/jaffle_shop/customers__dbt_tmp`
                ORDER BY customer_id ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([
                [1;["Alice"];["Anderson"];[2u];[300]];
                [2;["Bob"];["Brown"];[1u];[50]];
                [3;["Carol"];["Clark"];#;#]
            ])");
        }
    }

    Y_UNIT_TEST(MixedCreateAsSelect) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableHtapTx(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();

        {
            const TString query = R"(
                CREATE TABLE `/Root/SourceColumn` (
                    Col1 Uint64 NOT NULL,
                    Col2 Int32,
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN);

                CREATE TABLE `/Root/SourceRow` (
                    Col1 Uint64 NOT NULL,
                    Col2 String,
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW);
            )";

            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/SourceColumn` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
                REPLACE INTO `/Root/SourceRow` (Col1, Col2) VALUES
                    (1u, 'test1'), (100u, 'test2'), (10u, 'test3');
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }


        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/DestinationColumn` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN)
                AS SELECT l.Col1 As Col1, l.Col2 As Col2, r.Col2 As Col3
                FROM `/Root/SourceColumn` l JOIN `/Root/SourceRow` r
                ON l.Col1 = r.Col1
                WHERE l.Col1 != 10u;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }
        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/DestinationRow` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW)
                AS SELECT l.Col1 As Col1, l.Col2 As Col2, r.Col2 As Col3
                FROM `/Root/SourceColumn` l JOIN `/Root/SourceRow` r
                ON l.Col1 = r.Col1
                WHERE l.Col1 != 10u;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2, Col3 FROM `/Root/DestinationColumn` ORDER BY Col1 ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;[1];["test1"]];[100u;[100];["test2"]]])");
        }
        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2, Col3 FROM `/Root/DestinationRow` ORDER BY Col1 ASC;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;[1];["test1"]];[100u;[100];["test2"]]])");
        }
    }

    Y_UNIT_TEST(TableSink_ReplaceDataShardDataQuery) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString query = R"(
            CREATE TABLE `/Root/DataShard` (
                Col1 Uint32 NOT NULL,
                Col2 String,
                Col3 Int32 NOT NULL,
                PRIMARY KEY (Col1)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 16,
                UNIFORM_PARTITIONS = 16);

            CREATE TABLE `/Root/DataShard2` (
                Col1 Uint32 NOT NULL,
                Col2 String,
                Col3 Int32 NOT NULL,
                PRIMARY KEY (Col1)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 17,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 17,
                UNIFORM_PARTITIONS = 17);
        )";

        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto prepareResult = session.ExecuteDataQuery(R"(
                REPLACE INTO `/Root/DataShard` (Col1, Col2, Col3) VALUES
                    (10u, "test1", 10), (20u, "test2", 11), (2147483647u, "test3", 12), (2147483640u, NULL, 13);
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = session.ExecuteDataQuery(R"(
                SELECT COUNT(*) FROM `/Root/DataShard`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[4u]])", FormatResultSetYson(it.GetResultSet(0)));
        }

        {
            auto prepareResult = session.ExecuteDataQuery(R"(
                REPLACE INTO `/Root/DataShard2` SELECT * FROM `/Root/DataShard`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = session.ExecuteDataQuery(R"(
                SELECT COUNT(*) FROM `/Root/DataShard2`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[4u]])", FormatResultSetYson(it.GetResultSet(0)));
        }

        {
            auto prepareResult = session.ExecuteDataQuery(R"(
                REPLACE INTO `/Root/DataShard2` (Col1, Col2, Col3) VALUES
                    (11u, "test1", 10), (21u, "test2", 11), (2147483646u, "test3", 12), (2147483641u, NULL, 13);
                SELECT COUNT(*) FROM `/Root/DataShard`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = session.ExecuteDataQuery(R"(
                SELECT COUNT(*) FROM `/Root/DataShard2`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[8u]])", FormatResultSetYson(it.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST(CreateAsSelect_DisableDataShard) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableHtapTx(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(false);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "CTAS statement is disabled for row-oriented tables.", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = row) AS
                SELECT 1 AS Col1;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "CTAS statement is disabled for row-oriented tables.", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN) AS
                SELECT 1 AS Col1;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst2` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = column) AS
                SELECT 1 AS Col1;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Src` (
                    Col1 Uint32 NOT NULL,
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = row);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst3` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = column) AS
                SELECT * From `/Root/Src`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }


    Y_UNIT_TEST(CreateAsSelect_BadCases) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableHtapTx(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        const TString query = R"(
            CREATE TABLE `/Root/ColSrc` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);

            CREATE TABLE `/Root/RowSrc` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            )
            WITH (STORE = ROW, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);
        )";

        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/ColSrc` (Col1, Col2) VALUES (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/RowSrc` (Col1, Col2) VALUES (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE OR REPLACE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT * FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "OR REPLACE feature is supported only for EXTERNAL DATA SOURCE and EXTERNAL TABLE", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE IF NOT EXISTS TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT * FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "no viable alternative at input 'CREATE IF'", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    INDEX idx GLOBAL ON Col2,
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT * FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "extraneous input", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT Col1, 1 / (Col2 - 100) As Col2 FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT * FROM `/Root/RowDst` ORDER BY Col1;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(R"([[1u;[0]];[10u;[0]];[100u;#]])", FormatResultSetYson(result.GetResultSet(0)));

            result = client.ExecuteQuery(R"(
                DROP TABLE `/Root/RowDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT Col2 AS Col1, Col1 As Col2 FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT * FROM `/Root/RowDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());


            result = client.ExecuteQuery(R"(
                DROP TABLE `/Root/RowDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/ColDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN) AS
                SELECT Col2 AS Col1, Col1 As Col2 FROM `/Root/ColSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Nullable key column 'Col1", result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT * FROM `/Root/ColDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/ColDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN) AS
                SELECT Unwrap(Col2) AS Col1, Col1 As Col2 FROM `/Root/ColSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT * FROM `/Root/ColDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                DROP TABLE `/Root/ColDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowlDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = COLUMN) AS
                SELECT NotFound AS Col1, Col1 As Col2 FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "not found", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowSrc` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1, 2 As Col2;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "path exist", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/A` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1, 2 As Col2;

                CREATE TABLE `/Root/B` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1, 2 As Col2;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Multiple CTAS statements in one query are not supported", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/A` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1, 2 As Col2;

                REPLACE INTO `/Root/ColSrc` (Col1, Col2) VALUES (1u, 1), (100u, 100), (10u, 10);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "CTAS cannot be combined with other statements", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/A` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT 1 AS Col1, 2 As Col2;

                SELECT * FROM `/Root/ColSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "CTAS cannot be combined with other statements", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/RowDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT * FROM `/Root/ColSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT COUNT(*) FROM `/Root/RowDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(R"([[3u]])", FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/ColDst` (
                    PRIMARY KEY (Col1)
                )
                WITH (STORE = ROW) AS
                SELECT * FROM `/Root/RowSrc`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            result = client.ExecuteQuery(R"(
                SELECT COUNT(*) FROM `/Root/ColDst`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(R"([[3u]])", FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST_TWIN(ReadOverloaded, StreamLookup) {
        TKikimrSettings settings = TKikimrSettings().SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto writeSession = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        kikimr.RunCall([&]{ CreateSampleTablesWithIndex(session, false /* no need in table data */); return true; });

        {
            const TString query(StreamLookup
                ? Q1_(R"(
                        SELECT Value FROM `/Root/SecondaryKeys` VIEW Index WHERE Fk = 1
                    )")
                : Q1_(R"(
                        SELECT COUNT(a.Key) FROM `/Root/SecondaryKeys` as a;
                    )"));

            auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                if (ev->GetTypeRewrite() == TEvDataShard::TEvReadResult::EventType) {
                    auto* msg = ev->Get<TEvDataShard::TEvReadResult>();
                    msg->Record.MutableStatus()->SetCode(::Ydb::StatusIds::OVERLOADED);
                }

                return TTestActorRuntime::EEventAction::PROCESS;
            };

            runtime.SetObserverFunc(grab);
            auto future = kikimr.RunInThreadPool([&]{
                auto txc = TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx();
                return session.ExecuteDataQuery(query, txc).ExtractValueSync();
            });

            auto result = runtime.WaitFuture(future);
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStatus() == NYdb::EStatus::OVERLOADED);
        }
    }

    Y_UNIT_TEST(TableSinkWithSubquery) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString query = R"(
            CREATE TABLE `/Root/table1` (
                p1 Utf8,
                PRIMARY KEY (p1)
            )
            WITH (
                STORE = ROW
            );

            CREATE TABLE `/Root/table2` (
                p1 Utf8,
                PRIMARY KEY (p1)
            )
            WITH (
                STORE = ROW
            );
        )";

        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto prepareResult = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/table1` (p1) VALUES ("a") , ("b"), ("c");
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                $data2 = Cast(AsList() As List<Struct<p1: Utf8>>);

                /* query */
                SELECT d1.p1 AS p1,
                FROM `/Root/table1` AS d1
                CROSS JOIN AS_TABLE($data2) AS d2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(R"(
                $data2 = Cast(AsList() As List<Struct<p1: Utf8>>);

                /* query */
                INSERT INTO `/Root/table1`
                SELECT d1.p1 AS p1,
                FROM `/Root/table2` AS d1
                CROSS JOIN AS_TABLE($data2) AS d2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_QUAD(CreateAsSelectTypes, NotNull, IsOlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        {
            const TString createSource = std::format(R"(
                CREATE TABLE `/Root/Source` (
                    Key         Int8    NOT NULL,
                    CInt8       Int8         {0},
                    CUint8      Uint8        {0},
                    CInt16      Int16        {0},
                    CUint16     Uint16       {0},
                    CInt32      Int32        {0},
                    CUint32     Uint32       {0},
                    CInt64      Int64        {0},
                    CUint64     Uint64       {0},
                    CFloat      Float        {0},
                    CDouble     Double       {0},
                    CDate       Date         {0},
                    CDatetime       Datetime     {0},
                    CTimestamp      Timestamp    {0},
                    CDate32     Date32       {0},
                    CDatetime64     Datetime64   {0},
                    CTimestamp64        Timestamp64  {0},
                    CString     String       {0},
                    CUtf8       Utf8         {0},
                    CYson       Yson         {0},
                    CJson       Json         {0},
                    CJsonDocument       JsonDocument {0},
                    {1}
                    PRIMARY KEY (Key)
                );
                )",
                NotNull ? "NOT NULL" : "",
                IsOlap ? "" : std::format(R"(
                    CBool       Bool         {0},
                    CInterval       Interval     {0},
                    CInterval64     Interval64   {0},
                    CUuid       Uuid         {0},
                    CDyNumber       DyNumber     {0},)",
                    NotNull ? "NOT NULL" : ""));

            auto result = client.ExecuteQuery(createSource, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(std::format(R"(
                UPSERT INTO `/Root/Source` (
                    Key
                    , CInt8
                    , CUint8
                    , CInt16
                    , CUint16
                    , CInt32
                    , CUint32
                    , CInt64
                    , CUint64
                    , CFloat
                    , CDouble
                    , CDate
                    , CDatetime
                    , CTimestamp
                    , CDate32
                    , CDatetime64
                    , CTimestamp64
                    , CString
                    , CUtf8
                    , CYson
                    , CJson
                    , CJsonDocument
                    {0}
                )
                VALUES (
                    0
                    , 42
                    , 42
                    , 42
                    , 42
                    , 42
                    , 42
                    , 42
                    , 42
                    , CAST(42.0 AS Float)
                    , 42.0
                    , Date("2025-01-01")
                    , Datetime("2025-01-01T00:00:00Z")
                    , Timestamp("2025-01-01T00:00:00Z")
                    , Date("2025-01-01")
                    , Datetime("2025-01-01T00:00:00Z")
                    , Timestamp("2025-01-01T00:00:00Z")
                    , String("test")
                    , Utf8("test")
                    , Yson("<a=1>[3;%false]")
                    , Json(@@{{"a":1,"b":null}}@@)
                    , JsonDocument('{{"a":1,"b":null}}')
                    {1}
                );
            )",
            IsOlap ? "" : ", CBool, CInterval, CInterval64, CUuid, CDyNumber",
            IsOlap ? "" : ", False, Interval(\"P1DT2H3M4.567890S\"), Interval(\"P1DT2H3M4.567890S\"), Uuid(\"f9d5cc3f-f1dc-4d9c-b97e-766e57ca4ccb\"), DyNumber(\"42\")"),
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(std::format(R"(
                CREATE TABLE `/Root/Destination` (
                    PRIMARY KEY (Key)
                )
                WITH (STORE = {0})
                AS SELECT *
                FROM `/Root/Source`;
            )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto desc = session.DescribeTable("/Root/Destination").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

            auto columns = desc.GetTableDescription().GetTableColumns();
            for (const auto& column : columns) {
                if (column.Name == "Key") {
                    continue;
                }

                UNIT_ASSERT_VALUES_EQUAL(column.NotNull.value_or(false), NotNull && IsOlap);

                THashMap<TString, TString> nameToType = {
                    {"CBool",           "Bool"},
                    {"CInt8",           "Int8"},
                    {"CUint8",          "Uint8"},
                    {"CInt16",          "Int16"},
                    {"CUint16",         "Uint16"},
                    {"CInt32",          "Int32"},
                    {"CUint32",         "Uint32"},
                    {"CInt64",          "Int64"},
                    {"CUint64",         "Uint64"},
                    {"CFloat",          "Float"},
                    {"CDouble",         "Double"},
                    {"CDate",           "Date"},
                    {"CDatetime",       "Datetime"},
                    {"CTimestamp",      "Timestamp"},
                    {"CInterval",       "Interval"},
                    {"CDate32",         "Date32"},
                    {"CDatetime64",     "Datetime64"},
                    {"CTimestamp64",    "Timestamp64"},
                    {"CInterval64",     "Interval64"},
                    {"CString",         "String"},
                    {"CUtf8",           "Utf8"},
                    {"CYson",           "Yson"},
                    {"CJson",           "Json"},
                    {"CUuid",           "Uuid"},
                    {"CJsonDocument",   "JsonDocument"},
                    {"CDyNumber",       "DyNumber"},
                };
                if (!NotNull) {
                    for (auto& [_, type] : nameToType) {
                        type += "?";
                    }
                }

                UNIT_ASSERT_VALUES_EQUAL_C(nameToType.at(column.Name), column.Type.ToString(), column.Name);
            }
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsSelectBadTypes, IsOlap) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        {
            auto result = client.ExecuteQuery(std::format(R"(
                CREATE TABLE `/Root/Destination` (
                    PRIMARY KEY (Key)
                )
                WITH (STORE = {0})
                AS SELECT 1 AS Key, AsList(1, 2, 3, 4, 5) AS Value;
            )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid type for column: Value.", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(std::format(R"(
                CREATE TABLE `/Root/Destination` (
                    PRIMARY KEY (Key)
                )
                WITH (STORE = {0})
                AS SELECT 1 AS Key, NULL AS Value;
            )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid type for column: Value.", result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery(std::format(R"(
                CREATE TABLE `/Root/Destination` (
                    PRIMARY KEY (Key)
                )
                WITH (STORE = {0})
                AS SELECT 1 AS Key, [] AS Value;
            )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Invalid type for column: Value.", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsSelectWarningPolicy, WarningsAsErrors) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        auto result = client.ExecuteQuery(std::format(R"(
            PRAGMA Warning("{0}", "1101");
            CREATE TABLE `/Root/Destination` (
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN)
            AS SELECT 1u AS Col1, TablePath() AS Col2 FROM (SELECT 1u AS x);
        )", WarningsAsErrors ? "error" : "disable"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();

        const auto issues = result.GetIssues().ToString();
        if (WarningsAsErrors) {
            UNIT_ASSERT_C(!result.IsSuccess(), issues);
            UNIT_ASSERT_STRING_CONTAINS_C(issues, "TablePath will be empty", issues);
        } else {
            UNIT_ASSERT_C(result.IsSuccess(), issues);
            UNIT_ASSERT_C(issues.find("TablePath will be empty") == TString::npos, issues);
        }
    }

    Y_UNIT_TEST_TWIN(CreateAsSelectPath, UseTablePathPrefix) {
        const auto dirPath = UseTablePathPrefix ? "" : "/Root/test/";
        const auto pragma = UseTablePathPrefix ? "PRAGMA TablePathPrefix(\"/Root/test\");" : "";

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true).SetAuthToken("user0@builtin");;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        {
            auto driverConfig = TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("root@builtin");
            auto driver = TDriver(driverConfig);
            auto schemeClient = NYdb::NScheme::TSchemeClient(driver);

            {
                auto result = schemeClient.MakeDirectory("/Root/test").ExtractValueSync();
                AssertSuccessResult(result);
            }
            {
                NYdb::NScheme::TPermissions permissions("user0@builtin",
                    {"ydb.generic.read", "ydb.generic.write"}
                );
                auto result = schemeClient.ModifyPermissions("/Root/test",
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(permissions)
                ).ExtractValueSync();
                AssertSuccessResult(result);
            }
        }

        const TString query = std::format(R"(
            {1}
            CREATE TABLE `{0}Source` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            );
        )", dirPath, pragma);

        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        {
            auto prepareResult = client.ExecuteQuery(std::format(R"(
                {1}
                REPLACE INTO `{0}Source` (Col1, Col2) VALUES
                    (1u, 1), (100u, 100), (10u, 10);
            )", dirPath, pragma), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(std::format(R"(
                {1}
                CREATE TABLE `{0}Destination1` (
                    PRIMARY KEY (Col1)
                )
                AS SELECT Col2 As Col1, Col1 As Col2
                FROM `{0}Source`;
            )", dirPath, pragma), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(std::format(R"(
                {1}
                SELECT Col1, Col2 FROM `{0}Destination1`;
            )", dirPath, pragma), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[1];1u];[[10];10u];[[100];100u]])");
        }
    }

    Y_UNIT_TEST(UpdateThenDelete) {
        auto settings = TKikimrSettings().SetWithSampleTables(true);

        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetTableClient();

        {
            const TString query = R"(
                DECLARE $data AS List<Struct<
                    Key: String,
                    Value: String
                >>;

                UPSERT INTO KeyValue2 SELECT * FROM AS_TABLE($data);

                DELETE FROM KeyValue2 ON SELECT * FROM KeyValue2 AS a LEFT ONLY JOIN AS_TABLE($data) AS b USING (Key);
            )";

            TTypeBuilder builder;
            builder
                .BeginStruct()
                    .AddMember("Key", TTypeBuilder().Primitive(NYdb::EPrimitiveType::String).Build())
                    .AddMember("Value", TTypeBuilder().Primitive(NYdb::EPrimitiveType::String).Build())
                .EndStruct();

            auto params = client.GetParamsBuilder()
                .AddParam("$data")
                    .EmptyList(builder.Build())
                    .Build()
                .Build();

            auto session = client.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx(), std::move(params)).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        }
        {
            const TString query = R"(
                SELECT * FROM KeyValue2;
            )";

            auto session = client.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

            Cerr << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(0, result.GetResultSet(0).RowsCount());
        }
    }

    Y_UNIT_TEST(ExecuteWriteQuery) {
        using namespace fmt::literals;

        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        {   // Just generate table
            const auto sql = fmt::format(R"(
                CREATE TABLE test_table (
                    PRIMARY KEY (id)
                ) AS SELECT
                    ROW_NUMBER() OVER w AS id, data
                FROM
                    AS_TABLE(ListReplicate(<|data: '{data}'|>, 500000))
                WINDOW
                    w AS (ORDER BY data))",
                "data"_a = std::string(137, 'a')
            );
            const auto result = client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        Cerr << TInstant::Now() << " --------------- Start update ---------------\n";

        const auto hangingResult = client.ExecuteQuery(R"(
            UPDATE test_table SET data = "a"
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(hangingResult.GetStatus(), EStatus::SUCCESS, hangingResult.GetIssues().ToString());
    }

    Y_UNIT_TEST(CreateAsSelectView) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        Tests::NCommon::TLoggerInit(kikimr).SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS").Initialize();

        auto client = kikimr.GetQueryClient();

        {
            auto result = client.ExecuteQuery( R"(
                CREATE TABLE `l_source` (
                    id Uint64,
                    num Uint64,
                    unused String,
                    PRIMARY KEY (id)
                );

                CREATE TABLE `r_source` (
                    id Uint64,
                    id2 Uint64,
                    unused String,
                    PRIMARY KEY (id)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery( R"(
                CREATE VIEW `l`
                with (security_invoker = TRUE)
                AS (
                    SELECT
                        id,
                        num
                    FROM
                        `l_source`
                );

                CREATE VIEW `r`
                with (security_invoker = TRUE)
                AS (
                    SELECT
                        id,
                        id2
                    FROM
                        `r_source`
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                INSERT INTO `/Root/l_source` (id, num) VALUES
                    (1u, 1u), (100u, 100u), (10u, 10u);
                INSERT INTO `/Root/r_source` (id, id2) VALUES
                    (1u, 1u), (100u, 100u), (10u, 10u);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `table1`
                    (PRIMARY KEY (id))
                AS (
                    SELECT
                        id, num
                    FROM `l`
                )
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT id, num FROM `/Root/table1` ORDER BY id;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[1u];[1u]];[[10u];[10u]];[[100u];[100u]]])");
        }

        {
            auto prepareResult = client.ExecuteQuery(R"(
                CREATE TABLE `table2`
                    (PRIMARY KEY (id2))
                AS (
                    SELECT
                        r.id2 AS id2,
                        sum(l.num) AS num
                    FROM `l` AS l
                    LEFT JOIN `r` AS r ON l.id = r.id
                    GROUP BY r.id2
                )
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT id2, num FROM `/Root/table2` ORDER BY id2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[1u];[1u]];[[10u];[10u]];[[100u];[100u]]])");
        }
    }

     Y_UNIT_TEST(CreateTableAs_MkDir) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableMoveColumnTable(true);
        auto settings = TKikimrSettings().SetFeatureFlags(featureFlags).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(settings);

        const TString query = R"(
            CREATE TABLE `/Root/test_dir/Destination` (
                PRIMARY KEY (Col1)
            )
            WITH (STORE = ROW)
            AS SELECT 1u As Col1, 1u As Col2;
        )";

        auto client = kikimr.GetQueryClient();
        {
            auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT * FROM `/Root/test_dir/Destination` ORDER BY Col1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1u;1u]])");
        }
    }

    Y_UNIT_TEST(RejectSyntaxPgMarker) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        auto result = client.ExecuteQuery(
            "--!syntax_pg\nSELECT 1 AS result;",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "PostgreSQL syntax is not supported", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(RejectSyntaxPgProto) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        auto settings = NYdb::NQuery::TExecuteQuerySettings()
            .Syntax(NYdb::NQuery::ESyntax::Pg);

        auto result = client.ExecuteQuery(
            "SELECT 1 AS result",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
            settings
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "PostgreSQL syntax is not supported", result.GetIssues().ToString());
    }

    Y_UNIT_TEST(RejectSyntaxPgMarkerStream) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        auto it = client.StreamExecuteQuery(
            "--!syntax_pg\nSELECT 1 AS result;",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
        auto streamPart = it.ReadNext().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(streamPart.GetStatus(), EStatus::BAD_REQUEST, streamPart.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(streamPart.GetIssues().ToString(), "PostgreSQL syntax is not supported", streamPart.GetIssues().ToString());
    }

    Y_UNIT_TEST(RejectSyntaxPgProtoStream) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        auto settings = NYdb::NQuery::TExecuteQuerySettings()
            .Syntax(NYdb::NQuery::ESyntax::Pg);

        auto it = client.StreamExecuteQuery(
            "SELECT 1 AS result",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
            settings
        ).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
        auto streamPart = it.ReadNext().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(streamPart.GetStatus(), EStatus::BAD_REQUEST, streamPart.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(streamPart.GetIssues().ToString(), "PostgreSQL syntax is not supported", streamPart.GetIssues().ToString());
    }
}
Y_UNIT_TEST_SUITE(KqpQueryDiscard) {
    TKikimrRunner CreateKikimrWithDiscardSelect(bool useRealThreads = true) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableDiscardSelect(true);
        auto settings = TKikimrSettings(appConfig).SetUseRealThreads(useRealThreads);
        return TKikimrRunner(settings);
    }

    Y_UNIT_TEST(DiscardSelectSupport) {
        auto kikimr = CreateKikimrWithDiscardSelect();
        auto db = kikimr.GetQueryClient();
        auto tableClient = kikimr.GetTableClient();

        TVector<TString> queries = {
            "DISCARD SELECT 1",
            "DISCARD SELECT COUNT(*) FROM `/Root/EightShard`",
            "DISCARD SELECT 5 FROM (SELECT Key FROM `/Root/EightShard`)",
            R"(DISCARD SELECT e1.Key, e2.Value1
            FROM `/Root/EightShard` AS e1
            JOIN `/Root/TwoShard` AS e2 ON e1.Key = e2.Key)"
        };

        TVector<TString> invalidQueries = {
            "SELECT 5 FROM (DISCARD SELECT Key FROM `/Root/EightShard`)",
            "SELECT * FROM `/Root/EightShard` WHERE Key IN (DISCARD SELECT 1)",
            "SELECT 1 UNION ALL (DISCARD SELECT 2)",
            "SELECT (DISCARD SELECT 1) as result"
        };
        TVector<TString> invalidQueriesForDml = {
            "SELECT 1 UNION ALL DISCARD SELECT 2"
        };

        TVector<TString> intoResultQueries = {
            "SELECT 1 UNION ALL (SELECT 2 INTO RESULT foo)",
            "SELECT 1 UNION ALL (SELECT 2 INTO RESULT foo) UNION ALL SELECT 3"
        };

        for (const auto& query : queries) {
            auto result = db.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 0,
                "DISCARD SELECT should return no result sets for query: " << query);
        }
        {
            auto multiLineQuery = R"(SELECT 1; DISCARD SELECT 2; DISCARD SELECT COUNT(*) FROM `/Root/EightShard`;
                        SELECT MIN(Key) FROM `/Root/TwoShard`)";

                auto result = db.ExecuteQuery(multiLineQuery,
                        NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 2,
                "expect 2 result sets, got " << result.GetResultSets().size() << " instead");
        }

        //  backward compatibility: INTO RESULT in parentheses
        for (const auto& query : intoResultQueries) {
            auto result = db.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "INTO RESULT in parentheses should work (backward compatibility): " << query << ", error: " << result.GetIssues().ToString());
        }

        for (const auto& query : Concatenate(invalidQueries, invalidQueriesForDml)) {
            auto result = db.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(),
                "Query should fail: " << query);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                "DISCARD");
        }
        // backward compatibility test: dml
        {
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            for (auto& query : Concatenate(queries, invalidQueries)) {
                auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                UNIT_ASSERT_C(result.GetResultSets().size() > 0,
                    "DISCARD SELECT should return result sets for dml (backward compatibility) but got: " << result.GetResultSets().size() << " for query " << query);
            }
        }
        // backward compatibility test: scan
        for (auto& query : Concatenate(queries, invalidQueries)) {
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            auto collected = CollectStreamResult(it);
            UNIT_ASSERT_C(!collected.ResultSetYson.empty(),
                "DISCARD SELECT should return result sets for Scan query (backward compatibility), got empty for query: " << query);
        }

    }

    Y_UNIT_TEST(DiscardSelectEnsureExecuted) {
        auto kikimr = CreateKikimrWithDiscardSelect();
        auto db = kikimr.GetQueryClient();

        auto failingEnsureQuery = std::vector{R"(
            DISCARD SELECT Ensure(Data, Data > 1000000, "some error message") AS value
            FROM `/Root/EightShard`)",
            R"(DISCARD SELECT Ensure(r2, r2 > 100, "some error message") AS final
                FROM (SELECT Ensure(r1, r1 IS NOT NULL, "ok") AS r2
                FROM (SELECT Ensure(1, true, "ok") AS r1) AS t1) AS t2;)"
            };

        for (const auto& query : failingEnsureQuery) {
            auto result = db.ExecuteQuery(query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            UNIT_ASSERT_C(!result.IsSuccess(),
                "Query with DISCARD and failing Ensure should fail, proving Ensure is executed. Got status: " << result.GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "some error message");
        }
        auto passingEnsureQuery = R"(
            DISCARD SELECT Ensure(Data, Data < 1000000, "Data value out of range") AS value
            FROM `/Root/EightShard`
        )";

        auto result2 = db.ExecuteQuery(passingEnsureQuery,
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

        UNIT_ASSERT_C(result2.IsSuccess(), result2.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(result2.GetResultSets().size(), 0,
            "DISCARD SELECT should return no result sets, got: " << result2.GetResultSets().size());
    }

    Y_UNIT_TEST(NoChannelDataEventsWhenDiscard) {
        auto kikimr = CreateKikimrWithDiscardSelect(false);
        auto db = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        ui32 channelDataCount = 0;
        TActorId executerId;
        bool executerIdCaptured = false;

        auto observer = [&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NKikimr::NKqp::TEvKqpExecuter::TEvTxRequest::EventType && !executerIdCaptured) {
                executerId = ev->Recipient;
                executerIdCaptured = true;
                Cerr << "Captured ExecuterId: " << executerId << Endl;
            }
            if (ev->GetTypeRewrite() == NYql::NDq::TEvDqCompute::TEvChannelData::EventType) {
                auto& record = ev->Get<NYql::NDq::TEvDqCompute::TEvChannelData>()->Record;
                    Cerr << "ChannelData event detected, channelId: " << record.GetChannelData().GetChannelId()
                        << ", sender: " << ev->Sender << ", recipient: " << ev->Recipient << Endl;

                    if (executerIdCaptured && ev->Recipient == executerId) {
                        ++channelDataCount;
                        Cerr << "ChannelData sent to Executer! Count: " << channelDataCount << Endl;
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observer);

        Y_DEFER {
            runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);
        };

        {
            auto result = kikimr.RunCall([&] {
                return db.ExecuteQuery(R"(
                    pragma ydb.DqChannelVersion = "1";
                    DISCARD SELECT COUNT(*) FROM `/Root/TwoShard`;
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 0,
                "DISCARD SELECT should return no result sets");

            UNIT_ASSERT_VALUES_EQUAL_C(channelDataCount, 0,
                "ChannelData should not be sent when DISCARD is used, count: " << channelDataCount);
        }
        {
            channelDataCount = 0;
            executerIdCaptured = false;

            auto result = kikimr.RunCall([&] {
                return db.ExecuteQuery(R"(
                    pragma ydb.DqChannelVersion = "1";
                    SELECT COUNT(*) FROM `/Root/TwoShard`;
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(result.GetResultSets().size() > 0);

            UNIT_ASSERT_C(channelDataCount > 0,
                "ChannelDataCount for SELECT: " << channelDataCount);
        }
    }

    Y_UNIT_TEST(DiscardSelectMultiLine) {
        auto kikimr = CreateKikimrWithDiscardSelect();
        auto db = kikimr.GetQueryClient();

        auto verifyResultValue = [](auto& result, ui32 resultSetIndex, i32 expectedValue) {
            TResultSetParser parser(result.GetResultSet(resultSetIndex));
            UNIT_ASSERT_C(parser.TryNextRow(),
                "Failed to get row from result set " << resultSetIndex);
            UNIT_ASSERT_VALUES_EQUAL_C(parser.ColumnParser(0).GetInt32(), expectedValue,
                "Result set " << resultSetIndex << " has wrong value");
        };

        ExecuteQueryAndCheckResultSets(db,
            "DISCARD SELECT 1; DISCARD SELECT 2; DISCARD SELECT 3",
            0, "All DISCARD");

        ExecuteQueryAndCheckResultSets(db, R"(
            SELECT 1;
            DISCARD SELECT Ensure(Data, Data < 1000000, "Data value too large")
                FROM `/Root/EightShard`;
            SELECT 2
        )", 2, "DISCARD with Ensure");

        {
            auto result = ExecuteQueryAndCheckResultSets(db,
                "DISCARD SELECT 1; DISCARD SELECT 2; DISCARD SELECT 3; SELECT 4",
                1, "Interleaved DISCARD and normal results");
            verifyResultValue(result, 0, 4);
        }

        ExecuteQueryAndCheckResultSets(db, R"(
            DISCARD SELECT Key, COUNT(*) FROM `/Root/EightShard` GROUP BY Key;
            SELECT MIN(Key) FROM `/Root/TwoShard`
        )", 1, "DISCARD with aggregation");

        ExecuteQueryAndCheckResultSets(db, R"(
            DISCARD SELECT e1.Key, e2.Value1
            FROM `/Root/EightShard` AS e1
            JOIN `/Root/TwoShard` AS e2 ON e1.Key = e2.Key;
            SELECT 1
        )", 1, "DISCARD with JOIN");

        ExecuteQueryAndCheckResultSets(db, R"(
            DISCARD SELECT * FROM `/Root/EightShard` WHERE Key = 999999;
            SELECT 1
        )", 1, "DISCARD with empty result");

        ExecuteQueryAndCheckResultSets(db, R"(
            SELECT 3;
            DISCARD SELECT * FROM (SELECT Key FROM `/Root/EightShard` WHERE Key > 100);
            DISCARD SELECT 1;
            SELECT COUNT(*) FROM `/Root/TwoShard`;
        )", 2, "DISCARD with subquery");
        {
            auto result = ExecuteQueryAndCheckResultSets(db, R"(
                DISCARD SELECT * FROM `/Root/EightShard` LIMIT 5;
                SELECT COUNT(*) as cnt FROM `/Root/TwoShard`;
                DISCARD SELECT Key FROM `/Root/EightShard` WHERE Key < 200;
                SELECT MIN(Key) as min_key FROM `/Root/EightShard`
            )", 2, "Data Executor only");
        }
        {
            auto result = ExecuteQueryAndCheckResultSets(db, R"(SELECT 1; DISCARD SELECT 2; SELECT 3;
                                                                DISCARD SELECT 4; SELECT 5; DISCARD SELECT 6;
                                                                SELECT 7)", 4, "Many transactions (> 2)");
            auto resultValues = std::vector{1, 3, 5, 7};
            for (auto&& [i, value] : Enumerate(resultValues)) {
                verifyResultValue(result, i, value);
            }
        }
        {
            auto query = R"(sub = (DISCARD SELECT 1);
                                            SELECT * FROM $sub)";
            auto result = db.ExecuteQuery(query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(),
                "Query should fail: " << query);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                "DISCARD");
        }

    }

    Y_UNIT_TEST(DiscardSelectCrossTransactionDependency) {
        // $data is produced before the DISCARD statement and consumed after it.
        // The DISCARD of the middle statement must not cause $data's result to be dropped.
        auto kikimr = CreateKikimrWithDiscardSelect();
        auto db = kikimr.GetQueryClient();

        auto result = db.ExecuteQuery(R"(
            $data = SELECT Key FROM `/Root/EightShard` WHERE Key < 200;
            DISCARD SELECT COUNT(*) FROM `/Root/TwoShard`;
            SELECT Key FROM $data ORDER BY Key;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 1,
            "Expected 1 result set: DISCARD suppresses second statement");

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT_C(parser.TryNextRow(), "Result from $data must not be empty");
        UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser(0).GetOptionalUint64(), 101u);
        UNIT_ASSERT_C(parser.TryNextRow(), "Expected second row");
        UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser(0).GetOptionalUint64(), 102u);
        UNIT_ASSERT_C(parser.TryNextRow(), "Expected third row");
        UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser(0).GetOptionalUint64(), 103u);
        UNIT_ASSERT_C(!parser.TryNextRow(), "Expected exactly 3 rows");
    }

    Y_UNIT_TEST(DiscardSelectWithDml) {
        auto kikimr = CreateKikimrWithDiscardSelect();
        auto db = kikimr.GetQueryClient();

        const ui64 upsertKey = 42;
        const ui64 insertKey = 43;
        const TString upsertedValue = "Upserted";
        const TString insertedValue = "Inserted";

        // DML then DISCARD SELECT: UPSERT writes data, DISCARD SELECT returns nothing.
        {
            auto result = db.ExecuteQuery(Sprintf(R"(
                UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (%lluu, "%s");
                DISCARD SELECT * FROM `/Root/TwoShard` WHERE Key = %llu;
            )", upsertKey, upsertedValue.c_str(), upsertKey),
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            AssertSuccessResult(result);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 0,
                "Expected 0 result sets: UPSERT and DISCARD SELECT both produce no output");
        }
        {
            auto result = db.ExecuteQuery(Sprintf(R"(
                SELECT Value1 FROM `/Root/TwoShard` WHERE Key = %llu;
            )", upsertKey), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);
            CompareYson(Sprintf(R"([[["%s"]]])", upsertedValue.c_str()),
                FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = db.ExecuteQuery(Sprintf(R"(
                DISCARD SELECT Ensure(0, COUNT(*) < 100, "Table too large") FROM `/Root/EightShard`;
                INSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (%lluu, "%s");
            )", insertKey, insertedValue.c_str()),
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

            AssertSuccessResult(result);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 0,
                "Expected 0 result sets: DISCARD and INSERT both produce no output");
        }
        {
            auto result = db.ExecuteQuery(Sprintf(R"(
                SELECT Value1 FROM `/Root/TwoShard` WHERE Key = %llu;
            )", insertKey), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);
            CompareYson(Sprintf(R"([[["%s"]]])", insertedValue.c_str()),
                FormatResultSetYson(result.GetResultSet(0)));
        }
    }
}

} // namespace NKqp
} // namespace NKikimr
