#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/opt/rbo/kqp_plan_observer.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>

#include <mutex>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYqlTests;

bool HasOptimizerFallbackIssue(const NYdb::NIssue::TIssues& issues) {
    for (const auto& issue : issues) {
        if (issue.GetMessage().find("Compilation with the new RBO failed") != std::string::npos) { return true; }
    }
    return false;
}

struct TFrontendObserver final : IRBOPlanObserver {
    std::mutex Mutex;
    TString FallbackReason;
    bool LegacyStarted = false;
    bool NativeSelected = false;

    void OnFrontendSelected(bool native, TStringBuf reason) noexcept override {
        std::lock_guard guard(Mutex);
        // KQP reports the fallback reason first, then starts the legacy frontend.
        if (native) {
            NativeSelected = true;
        } else if (reason.empty()) {
            LegacyStarted = true;
        } else {
            FallbackReason = reason;
        }
    }

    void OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot&) noexcept override {}
    void OnPlanSerializationFailed(TStringBuf) noexcept override {}
};

} // namespace

Y_UNIT_TEST_SUITE(KqpNewYqlParserFallback) {
    Y_UNIT_TEST_TWIN(DecimalLambdasAndOrderedColumns, NativeParser) {
        NKikimrConfig::TAppConfig app;
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(NativeParser);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TCapturedLog logs(true);
        auto settings = TKikimrSettings(app).SetLogCapture(logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto logStart = logs.Snapshot().size();
        const auto result = session.ExecuteQuery(R"(
            PRAGMA OrderedColumns = 'true';
            $todecimal = ($x, $p, $s) -> { return cast(cast($x as string?) as decimal($p,$s)); };
            SELECT $todecimal(Key, '22', '9') = CAST(Key AS Decimal(22,9)) AS z,
                $todecimal('12.34', '12', '2') = Decimal('12.34', 12, 2) AS a
            FROM `/Root/TwoShard` ORDER BY Key LIMIT 1;
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[[%true];[%true]]]");
        const auto& columns = result.GetResultSet(0).GetColumnsMeta();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(columns[0].Name, "z");
        UNIT_ASSERT_VALUES_EQUAL(columns[1].Name, "a");
        if (NativeParser) {
            const auto evidence = logs.Snapshot().substr(logStart);
            UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), evidence);
            UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
        }
    }

    Y_UNIT_TEST(TableRowUsesNativeInputColumns) {
        NKikimrConfig::TAppConfig app;
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TCapturedLog logs(true);
        auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto check = [&](const TString& sql, const TString& expected) {
            const auto start = logs.Snapshot().size();
            const auto result = session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), expected);
            const auto evidence = logs.Snapshot().substr(start);
            UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), evidence);
            UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
        };
        check("SELECT TableRow() FROM (SELECT 1 AS x) AS a JOIN (SELECT 2 AS y) AS b ON a.x < b.y;", "[[[1;2]]]");
        check("SELECT TableRow().x FROM (SELECT 3 AS x) AS a;", "[[3]]");
        check("SELECT TableRow() FROM (SELECT 1 AS k) AS a JOIN (SELECT 1 AS k) AS b ON a.k = b.k;", "[[[1]]]");

        for (const auto* sql : {"SELECT TableRow();", "SELECT TableRow(x) FROM (SELECT 1 AS x) AS a;"}) {
            const auto result = session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), sql);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "TableRow requires");
        }
    }

    Y_UNIT_TEST_TWIN(KeylessJoins, BlockHashJoin) {
        NKikimrConfig::TAppConfig app;
        auto* yqlLog = app.MutableLogConfig()->AddEntry();
        yqlLog->SetComponent("KQP_YQL");
        yqlLog->SetLevel(NActors::NLog::PRI_INFO);
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableInlineJoinFiltersAfterCBO(false);
        config->SetUseBlockHashJoin(BlockHashJoin);
        config->SetCompileQueryCacheSize(0);
        TCapturedLog logs(true);
        auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        TKikimrRunner kikimr(settings);
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto schema = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/a` (id Int64 NOT NULL, v Int64 NOT NULL, PRIMARY KEY(id));
            CREATE TABLE `/Root/b` (id Int64 NOT NULL, v Int64, PRIMARY KEY(id));
            CREATE TABLE `/Root/empty` (id Int64 NOT NULL, v Int64, PRIMARY KEY(id));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto inserted = session.ExecuteQuery(R"(
            UPSERT INTO `/Root/a` (id, v) VALUES (1l, 1l), (2l, 1l);
            UPSERT INTO `/Root/b` (id, v) VALUES (1l, 5l), (2l, 20l), (3l, 20l), (4l, NULL);
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        TVector<std::pair<TString, TString>> queries = {
            // COUNT(*) prunes all input columns. A constant ON predicate must still preserve unmatched rows.
            {"SELECT COUNT(*) AS cnt FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON TRUE;", "[[8u]]"},
            {"SELECT COUNT(*) AS cnt FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON FALSE;", "[[6u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON FALSE AND b.v > 10;", "[[6u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a FULL JOIN `/Root/empty` AS b ON TRUE;", "[[2u]]"},
            {"SELECT COUNT(*) FROM `/Root/empty` AS a FULL JOIN `/Root/b` AS b ON TRUE;", "[[4u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON 1 = 1;", "[[8u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON 1 = 0;", "[[6u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a INNER JOIN `/Root/b` AS b ON TRUE;", "[[8u]]"},
            {"SELECT COUNT(*) FROM `/Root/a` AS a INNER JOIN `/Root/b` AS b ON FALSE;", "[[0u]]"},
            {"SELECT a.id, b.id, b.v FROM `/Root/a` AS a LEFT JOIN `/Root/b` AS b ON TRUE ORDER BY a.id, b.id;",
                "[[1;[1];[5]];[1;[2];[20]];[1;[3];[20]];[1;[4];#];"
                "[2;[1];[5]];[2;[2];[20]];[2;[3];[20]];[2;[4];#]]"},
            {"SELECT a.v, b.v FROM `/Root/a` AS a LEFT JOIN `/Root/b` AS b ON b.v > 10 ORDER BY a.v, b.v;",
                "[[1;[20]];[1;[20]];[1;[20]];[1;[20]]]"},
            {"SELECT a.id, b.v FROM `/Root/a` AS a LEFT JOIN `/Root/b` AS b ON b.v > 100 ORDER BY a.id;",
                "[[1;#];[2;#]]"},
            {"SELECT a.id, b.v FROM `/Root/a` AS a LEFT JOIN `/Root/empty` AS b ON TRUE ORDER BY a.id;",
                "[[1;#];[2;#]]"},
            {"SELECT a.id, b.v FROM `/Root/a` AS a LEFT JOIN `/Root/b` AS b ON FALSE ORDER BY a.id;",
                "[[1;#];[2;#]]"},
            {"SELECT a.id, b.v FROM `/Root/empty` AS a LEFT JOIN `/Root/b` AS b ON TRUE;", "[]"},
            {"SELECT a.id, b.id, b.v FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON TRUE ORDER BY a.id, b.id;",
                "[[[1];[1];[5]];[[1];[2];[20]];[[1];[3];[20]];[[1];[4];#];"
                "[[2];[1];[5]];[[2];[2];[20]];[[2];[3];[20]];[[2];[4];#]]"},
            {"SELECT a.id, b.id, b.v FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON FALSE ORDER BY a.id, b.id;",
                "[[#;[1];[5]];[#;[2];[20]];[#;[3];[20]];[#;[4];#];[[1];#;#];[[2];#;#]]"},
            {"SELECT a.id, b.id, b.v FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON b.v > 10 ORDER BY a.id, b.id;",
                "[[#;[1];[5]];[#;[4];#];[[1];[2];[20]];[[1];[3];[20]];[[2];[2];[20]];[[2];[3];[20]]]"},
            {"SELECT a.id, b.id, b.v FROM `/Root/a` AS a FULL JOIN `/Root/b` AS b ON b.v > a.id * 10 ORDER BY a.id, b.id;",
                "[[#;[1];[5]];[#;[4];#];[[1];[2];[20]];[[1];[3];[20]];[[2];#;#]]"},
            {"SELECT a.id, b.id FROM `/Root/a` AS a FULL JOIN `/Root/empty` AS b ON TRUE ORDER BY a.id;",
                "[[[1];#];[[2];#]]"},
            {"SELECT a.id, b.id FROM `/Root/empty` AS a FULL JOIN `/Root/b` AS b ON TRUE ORDER BY b.id;",
                "[[#;[1]];[#;[2]];[#;[3]];[#;[4]]]"},
            {"SELECT a.id, b.id FROM `/Root/empty` AS a FULL JOIN `/Root/empty` AS b ON TRUE;", "[]"},
        };
        for (const bool only : {false, true}) {
            const TString join = only ? " LEFT ONLY JOIN " : " LEFT SEMI JOIN ";
            const TString prefix = "SELECT a.id FROM `/Root/a` AS a" + join + "`/Root/b` AS b ON ";
            // Matching RHS duplicates must not multiply left rows. For LEFT ONLY,
            // ON TRUE must exclude every left row when the RHS is nonempty.
            queries.emplace_back(prefix + "TRUE ORDER BY a.id;", only ? "[]" : "[[1];[2]]");
            queries.emplace_back(prefix + "FALSE ORDER BY a.id;", only ? "[[1];[2]]" : "[]");
            queries.emplace_back(prefix + "b.v > 10 ORDER BY a.id;", only ? "[]" : "[[1];[2]]");
            queries.emplace_back(prefix + "b.v > 100 ORDER BY a.id;", only ? "[[1];[2]]" : "[]");
            queries.emplace_back(prefix + "a.id = 1 ORDER BY a.id;", only ? "[[2]]" : "[[1]]");
            queries.emplace_back(prefix + "b.v > a.id * 10 ORDER BY a.id;", only ? "[[2]]" : "[[1]]");
            queries.emplace_back("SELECT a.v FROM `/Root/a` AS a" + join + "`/Root/b` AS b ON " +
                (only ? "FALSE" : "TRUE") + " ORDER BY a.v;", "[[1];[1]]");
            queries.emplace_back("SELECT a.id FROM `/Root/a` AS a" + join + "`/Root/empty` AS b ON TRUE ORDER BY a.id;",
                only ? "[[1];[2]]" : "[]");
            queries.emplace_back("SELECT a.id FROM `/Root/empty` AS a" + join + "`/Root/b` AS b ON TRUE;", "[]");
            queries.emplace_back("SELECT a.id FROM `/Root/empty` AS a" + join + "`/Root/empty` AS b ON TRUE;", "[]");
        }
        const TString pragmas = "PRAGMA ydb.HashJoinMode = 'grace'; "
            "PRAGMA ydb.CostBasedOptimizationLevel = '4'; ";
        const auto explain = session.ExecuteQuery(pragmas + queries.front().first, NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
        const TString ast{*explain.GetStats()->GetAst()};
        UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("BlockHashJoinCore"), BlockHashJoin, ast);
        UNIT_ASSERT_STRING_CONTAINS(ast, "left_join_key");
        UNIT_ASSERT_STRING_CONTAINS(ast, "right_join_key");
        if (!BlockHashJoin) {
            // CBO can choose a map join for these small inputs.
            UNIT_ASSERT_C(ast.Contains("GraceJoinCore") || ast.Contains("MapJoinCore"), ast);
        }
        for (const auto& [sql, expected] : queries) {
            const auto logStart = logs.Snapshot().size();
            const auto result = session.ExecuteQuery(pragmas + sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), expected);
            const auto evidence = logs.Snapshot().substr(logStart);
            UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), evidence);
            UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
        }
    }

    Y_UNIT_TEST_TWIN(SharedVolatileBindingsUseExplicitFrontendFallback, CompilerOptimizations) {
        NKikimrConfig::TAppConfig app;
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableCompilerOptimizations(CompilerOptimizations);
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableNewRBOPhysicalStagePeephole(false);
        // Dispatch compile events through the test runtime so the observer can attach to this request.
        TKikimrRunner kikimr(TKikimrSettings(app).SetWithSampleTables(false).SetUseRealThreads(false));
        auto session = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().GetSession(); });
        const auto created = kikimr.RunCall([&] {
            return session.ExecuteQuery("CREATE TABLE `/Root/t` (id Int64 NOT NULL, PRIMARY KEY(id));",
                NQuery::TTxControl::NoTx()).GetValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto inserted = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO `/Root/t` (id) VALUES (1), (2);",
                NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
        for (const bool sharedQuery : {true, false}) {
            const auto before = GetNewRBOCompileCounters(kikimr);
            const TString traceId = sharedQuery ? "fallback/shared-query" : "fallback/shared-scalar";
            const auto frontend = std::make_shared<TFrontendObserver>();
            auto observer = kikimr.GetTestServer().GetRuntime()->AddObserver<TEvKqp::TEvCompileRequest>(
                [traceId, frontend](TEvKqp::TEvCompileRequest::TPtr& event) {
                    const auto& context = event->Get()->UserRequestContext;
                    if (context && context->TraceId == traceId) {
                        context->RBOPlanObserver = frontend;
                    }
                });
            const TString sql = sharedQuery
                ? "$q = SELECT id, CAST(RandomUuid(id) AS Utf8) AS value FROM `/Root/t`; "
                    "$alias = $q; SELECT * FROM $q ORDER BY id; SELECT * FROM $alias ORDER BY id;"
                : "$x = RandomUuid(1); SELECT CAST($x AS Utf8) AS a, CAST($x AS Utf8) AS b;";
            const auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx(),
                    NQuery::TExecuteQuerySettings().TraceId(traceId)).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            if (sharedQuery) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 2);
                // This port preserves the branch's legacy optimizer behavior.
                // The POC's cross-result sharing rewrite is not imported; this
                // test verifies explicit frontend fallback, not that rewrite.
                UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).RowsCount(), 2);
            } else {
                TResultSetParser parser(result.GetResultSet(0));
                UNIT_ASSERT(parser.TryNextRow());
                const auto a = parser.ColumnParser("a").GetUtf8();
                const auto b = parser.ColumnParser("b").GetUtf8();
                UNIT_ASSERT_VALUES_EQUAL(a, b);
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 1);
            UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
            const TString reason = sharedQuery ? "Native multi-result named query sharing" : "shared scalar value bindings";
            std::lock_guard guard(frontend->Mutex);
            UNIT_ASSERT_C(frontend->FallbackReason.Contains(reason), traceId << " expected " << reason
                << ", got " << frontend->FallbackReason);
            UNIT_ASSERT_C(frontend->LegacyStarted, traceId);
            UNIT_ASSERT_C(!frontend->NativeSelected, traceId);
        }
    }

    Y_UNIT_TEST(HavingFiltersGroupsBeforeWindows) {
        for (const bool native : {false, true}) {
            NKikimrConfig::TAppConfig app;
            auto* config = app.MutableTableServiceConfig();
            config->SetEnableNewYqlParser(native);
            config->SetEnableNewRBO(true);
            config->SetEnableFallbackOnRowTables(false);
            config->SetEnableFallbackOnDML(false);
            config->SetEnableFallbackOnMultipleStatements(false);
            config->SetEnableFallbackToYqlOptimizer(false);
            config->SetCompileQueryCacheSize(0);
            TCapturedLog logs(true);
            auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
            settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
            settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
            TKikimrRunner kikimr(settings);
            auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto schema = tableSession.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64 NOT NULL, PRIMARY KEY(k));").GetValueSync();
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto inserted = session.ExecuteQuery("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 5l), (2l, 20l);",
                NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            const TString total = "COALESCE(SUM(SUM(v)) OVER (), 0l) AS total";
            TVector<std::pair<TString, TString>> queries{
                {"SELECT k, COALESCE(SUM(v), 0l) AS s, " + total +
                    " FROM `/Root/t` GROUP BY k HAVING SUM(v) > 10 ORDER BY k;", "[[2;20;20]]"},
                {"SELECT k, COALESCE(SUM(v), 0l) + 1 AS s, " + total +
                    " FROM `/Root/t` GROUP BY k HAVING COALESCE(SUM(v), 0l) + 1 > 10 ORDER BY k;", "[[2;21;20]]"},
                {"SELECT k, " + total + " FROM `/Root/t` GROUP BY k HAVING SUM(v) > 100;", "[]"},
                {"SELECT k, RANK() OVER (ORDER BY k) AS r FROM `/Root/t` GROUP BY k HAVING SUM(v) > 10;", "[[2;1u]]"},
                {"SELECT k, COALESCE(SUM(SUM(v)) OVER (PARTITION BY SUM(v) % 5), 0l) AS total "
                    "FROM `/Root/t` GROUP BY k HAVING SUM(v) > 10;", "[[2;20]]"}};
            // The native resolver also supports SELECT aliases in HAVING.
            // The legacy frontend rejects these queries before RBO lowering.
            if (native) {
                queries.emplace_back("SELECT k, COALESCE(SUM(v), 0l) AS s, " + total +
                    " FROM `/Root/t` GROUP BY k HAVING s > 10 ORDER BY k;", "[[2;20;20]]");
                queries.emplace_back("SELECT k, COALESCE(SUM(v), 0l) + 1 AS s, " + total +
                    " FROM `/Root/t` GROUP BY k HAVING s > 10 ORDER BY k;", "[[2;21;20]]");
            }
            for (const auto& [sql, expected] : queries) {
                const auto logStart = logs.Snapshot().size();
                const auto result = session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
                CompareYson(FormatResultSetYson(result.GetResultSet(0)), expected);
                if (native) {
                    const auto evidence = logs.Snapshot().substr(logStart);
                    UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), evidence);
                    UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
                }
            }
        }
    }

    Y_UNIT_TEST(DeclaredParametersAndNativeWritesPreserveRowsAndIndexes) {
        TString groupedBaseline;
        for (const bool enable : {false, true}) {
            NKikimrConfig::TAppConfig app;
            auto* config = app.MutableTableServiceConfig();
            config->SetEnableNewYqlParser(enable);
            config->SetEnableNewRBO(true);
            config->SetEnableFallbackOnRowTables(false);
            config->SetEnableFallbackOnDML(false);
            config->SetEnableFallbackToYqlOptimizer(false);
            config->SetEnableFallbackOnMultipleStatements(false);
            config->SetEnableIndexStreamWrite(true);
            config->SetCompileQueryCacheSize(0);
            TCapturedLog logs(true);
            auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
            settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
            settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
            TKikimrRunner kikimr(settings);
            auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto schema = tableSession.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/t` (id Int64 NOT NULL, value String, a Int32 NOT NULL, "
                "PRIMARY KEY(id), INDEX by_value GLOBAL ON (value));").GetValueSync();
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            const auto start = logs.Snapshot().size();
            auto params = TParamsBuilder().AddParam("$items").BeginList()
                .AddListItem().BeginStruct().AddMember("id").Int64(1).AddMember("value").OptionalString("a")
                    .AddMember("a").Int32(1).EndStruct()
                .AddListItem().BeginStruct().AddMember("id").Int64(2).AddMember("value").OptionalString("b")
                    .AddMember("a").Int32(2).EndStruct()
                .EndList().Build().Build();
            const auto insert = session.ExecuteQuery(
                "DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; "
                "INSERT INTO `/Root/t` SELECT * FROM AS_TABLE($items);",
                NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
            UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
            UNIT_ASSERT(insert.GetResultSets().empty());
            const auto execute = [&](const TString& sql) {
                auto result = session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
                return result;
            };
            execute("INSERT INTO `/Root/t` (id, value, a) SELECT id + 10, value, a FROM `/Root/t`;");
            execute("UPDATE `/Root/t` SET value = 'changed', a = a + 10 WHERE id = 1;");
            execute("DELETE FROM `/Root/t` WHERE id = 2;");
            const auto rows = execute("SELECT id, value, a FROM `/Root/t` ORDER BY id;");
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(rows.GetResultSet(0)),
                "[[1;[\"changed\"];11];[11;[\"a\"];1];[12;[\"b\"];2]]");
            const auto uuids = execute("SELECT CAST(RandomUuid(id) AS Utf8) FROM `/Root/t`;");
            TResultSetParser uuidRows(uuids.GetResultSet(0));
            THashSet<TString> uniqueUuids;
            while (uuidRows.TryNextRow()) {
                const auto value = uuidRows.ColumnParser(0).GetUtf8();
                UNIT_ASSERT_VALUES_EQUAL(value.size(), 36);
                uniqueUuids.insert(TString(value));
            }
            UNIT_ASSERT_VALUES_EQUAL(uniqueUuids.size(), 3);
            const auto duplicate = session.ExecuteQuery(
                "INSERT INTO `/Root/t` SELECT 1 AS id, 'duplicate' AS value, 0 AS a;",
                NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT(!duplicate.IsSuccess());
            if (enable) {
                const TString marker = "New YQL native execution contract built";
                size_t count = 0;
                const auto deadline = TInstant::Now() + TDuration::Seconds(10);
                TString text;
                do {
                    text = logs.Snapshot().substr(start);
                    count = 0;
                    for (size_t pos = text.find(marker); pos != TString::npos; pos = text.find(marker, pos + marker.size())) { ++count; }
                    if (count < 7) { Sleep(TDuration::MilliSeconds(10)); }
                } while (count < 7 && TInstant::Now() < deadline);
                UNIT_ASSERT_VALUES_EQUAL_C(count, 7, text);
                UNIT_ASSERT_C(!text.Contains("New YQL parser fallback:"), text);
            }
            // Read the secondary index explicitly; VIEW itself can use the legacy frontend.
            const auto indexed = execute("SELECT id FROM `/Root/t` VIEW by_value WHERE value = 'changed';");
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(indexed.GetResultSet(0)), "[[1]]");
            for (const TString sql : {
                "DECLARE $_ AS Int64; SELECT 1;",
                "INSERT INTO `/Root/t` SELECT 'missing key' AS value, 1 AS a;",
                "INSERT INTO `/Root/t` SELECT 'wrong type' AS id, 1 AS a;",
                "UPDATE `/Root/t` SET id = id + 1;"}) {
                const auto invalid = session.ExecuteQuery(sql, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
                UNIT_ASSERT_C(!invalid.IsSuccess(), sql);
            }
            execute("UPDATE `/Root/t` ON SELECT id, a + 1 AS a FROM `/Root/t` WHERE id = 1;");
            const auto updated = execute("SELECT a FROM `/Root/t` WHERE id = 1;");
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(updated.GetResultSet(0)), "[[12]]");
            auto groupParams = TParamsBuilder().AddParam("$x").Int64(5).Build().Build();
            const auto grouped = session.ExecuteQuery(
                "PRAGMA YqlSelectAllowUnnamedGroupByExpr; "
                "DECLARE $x AS Int64; SELECT $x AS k, SUM(id + $x) FROM `/Root/t` GROUP BY $x;",
                NQuery::TTxControl::BeginTx().CommitTx(), groupParams).GetValueSync();
            UNIT_ASSERT_C(grouped.IsSuccess(), grouped.GetIssues().ToString());
            if (!enable) { groupedBaseline = FormatResultSetYson(grouped.GetResultSet(0)); }
            else { UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(grouped.GetResultSet(0)), groupedBaseline); }

            const auto duplicateDeclare = session.ExecuteQuery(
                "DECLARE $x AS Int64; DECLARE $x AS String; SELECT $x + 1;",
                NQuery::TTxControl::BeginTx().CommitTx(), groupParams).GetValueSync();
            UNIT_ASSERT_C(duplicateDeclare.IsSuccess(), duplicateDeclare.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(duplicateDeclare.GetResultSet(0)), "[[6]]");

            const auto decimalSchema = tableSession.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/d` (k Decimal(7,0), id Int64 NOT NULL, PRIMARY KEY(k));").GetValueSync();
            UNIT_ASSERT_C(decimalSchema.IsSuccess(), decimalSchema.GetIssues().ToString());
            const auto decimalData = tableSession.ExecuteDataQuery(
                "UPSERT INTO `/Root/d` (k,id) VALUES (NULL,1),(Decimal('2',7,0),2);",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(decimalData.IsSuccess(), decimalData.GetIssues().ToString());
            const auto nullBound = execute("SELECT id FROM `/Root/d` WHERE k IS NULL;");
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(nullBound.GetResultSet(0)), "[[1]]");
        }
    }

    Y_UNIT_TEST(NativeValuesWriteModesAndReturning) {
        TVector<TString> baseline;
        for (const bool enable : {false, true}) {
            NKikimrConfig::TAppConfig app;
            auto* config = app.MutableTableServiceConfig();
            config->SetEnableNewYqlParser(enable);
            config->SetEnableNewRBO(true);
            config->SetEnableFallbackOnRowTables(false);
            config->SetEnableFallbackOnDML(false);
            config->SetEnableFallbackOnMultipleStatements(false);
            config->SetEnableNewRBOPhysicalStagePeephole(false);
            config->SetEnableFallbackToYqlOptimizer(false);
            config->SetEnableIndexStreamWrite(true);
            config->SetCompileQueryCacheSize(0);
            TCapturedLog logs(true);
            auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
            settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
            settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
            TKikimrRunner kikimr(settings);
            auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto schema = tableSession.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/w` (id Uint64 NOT NULL, value String, extra Int32, "
                "PRIMARY KEY(id), INDEX by_value GLOBAL ON(value));").GetValueSync();
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            const auto start = logs.Snapshot().size();
            const TVector<TString> queries = {
                "INSERT INTO w (id,value,extra) VALUES (1,'one',10),(2,'two',20);",
                "UPSERT INTO w (id,value) VALUES (1,'changed') RETURNING id,value,extra;",
                "REPLACE INTO w (id,value) SELECT 1u,'replaced' RETURNING *;",
                "UPDATE w ON (id,extra) VALUES (1,30),(99,99) RETURNING id,extra;",
                "DELETE FROM w ON (id) VALUES (2) RETURNING id,value,extra;",
                "INSERT OR REVERT INTO w (id,value) VALUES (3,'three');",
                "DELETE FROM w WHERE id=3 RETURNING id,value;",
                "UPDATE w SET extra=extra+1 WHERE id=1 RETURNING id,extra;",
                "SELECT id,value,extra FROM w ORDER BY id;",
            };
            size_t index = 0;
            for (const auto& sql : queries) {
                const auto result = session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
                TString actual;
                for (const auto& rows : result.GetResultSets()) { actual += FormatResultSetYson(rows); }
                if (!enable) { baseline.push_back(actual); }
                else { UNIT_ASSERT_VALUES_EQUAL_C(actual, baseline.at(index), sql); }
                if (index == 1) { UNIT_ASSERT_VALUES_EQUAL(actual, "[[1u;[\"changed\"];[10]]]"); }
                if (index == 8) { UNIT_ASSERT_VALUES_EQUAL(actual, "[[1u;[\"replaced\"];[31]]]"); }
                ++index;
            }
            if (enable) {
                const TString marker = "New YQL native execution contract built";
                const auto deadline = TInstant::Now() + TDuration::Seconds(10);
                TString text;
                size_t count = 0;
                do {
                    text = logs.Snapshot().substr(start);
                    count = 0;
                    for (size_t pos = text.find(marker); pos != TString::npos; pos = text.find(marker, pos + marker.size())) { ++count; }
                    if (count < queries.size()) { Sleep(TDuration::MilliSeconds(10)); }
                } while (count < queries.size() && TInstant::Now() < deadline);
                UNIT_ASSERT_VALUES_EQUAL_C(count, queries.size(), text);
                UNIT_ASSERT_C(!text.Contains("New YQL parser fallback:") && !text.Contains("New YQL frontend fallback:"), text);
            }
            const auto indexed = session.ExecuteQuery("SELECT id FROM w VIEW by_value WHERE value='replaced';",
                NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(indexed.IsSuccess(), indexed.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(indexed.GetResultSet(0)), "[[1u]]");
        }
    }

    Y_UNIT_TEST_TWIN(NativeCatalogAndResultContract, CompilerOptimizations) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableCompilerOptimizations(CompilerOptimizations);
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        TCapturedLog logs(true);
        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false).SetLogCapture(logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        TKikimrRunner kikimr(settings);
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto scheme = tableSession.ExecuteSchemeQuery(
            "CREATE TABLE `/Root/a` (id Int64 NOT NULL, value String, PRIMARY KEY(id));"
            "CREATE TABLE `/Root/b` (id Int64 NOT NULL, PRIMARY KEY(id));").GetValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto rows = TValueBuilder().BeginList()
            .AddListItem().BeginStruct().AddMember("id").Int64(1).AddMember("value").OptionalString("one").EndStruct()
            .AddListItem().BeginStruct().AddMember("id").Int64(2).AddMember("value").OptionalString("two").EndStruct()
            .EndList().Build();
        auto write = kikimr.GetTableClient().BulkUpsert("/Root/a", std::move(rows)).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        auto keys = TValueBuilder().BeginList().AddListItem().BeginStruct().AddMember("id").Int64(2).EndStruct().EndList().Build();
        auto writeKeys = kikimr.GetTableClient().BulkUpsert("/Root/b", std::move(keys)).GetValueSync();
        UNIT_ASSERT_C(writeKeys.IsSuccess(), writeKeys.GetIssues().ToString());

        const auto start = logs.Snapshot().size();
        auto joined = session.ExecuteQuery(
            "PRAGMA TablePathPrefix = '/Root'; WITH c AS (SELECT id FROM b) "
            "SELECT a.id AS id, a.value AS value FROM a JOIN c ON a.id = c.id ORDER BY a.id;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(joined.IsSuccess(), joined.GetIssues().ToString());
        CompareYson(FormatResultSetYson(joined.GetResultSet(0)), R"([[2;["two"]]])");
        UNIT_ASSERT_VALUES_EQUAL(joined.GetResultSet(0).GetColumnsMeta()[0].Name, "id");
        UNIT_ASSERT_VALUES_EQUAL(joined.GetResultSet(0).GetColumnsMeta()[1].Name, "value");
        // Qualified stars are supported natively even though the legacy
        // forced-YqlSelect translator cannot supply a comparison result.
        auto mixedStar = session.ExecuteQuery("SELECT 1 AS z, a.* FROM `/Root/a` AS a ORDER BY id;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(mixedStar.IsSuccess(), mixedStar.GetIssues().ToString());
        CompareYson(FormatResultSetYson(mixedStar.GetResultSet(0)), R"([[1;1;["one"]];[1;2;["two"]]])");
        auto qualifiedStar = session.ExecuteQuery(
            "SELECT a.* FROM `/Root/a` AS a JOIN `/Root/b` AS b ON a.id = b.id ORDER BY a.id;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(qualifiedStar.IsSuccess(), qualifiedStar.GetIssues().ToString());
        CompareYson(FormatResultSetYson(qualifiedStar.GetResultSet(0)), R"([[2;["two"]]])");
        auto scan = kikimr.GetTableClient().StreamExecuteScanQuery(
            "SELECT id FROM `/Root/b` ORDER BY id;").GetValueSync();
        UNIT_ASSERT_C(scan.IsSuccess(), scan.GetIssues().ToString());
        CompareYson(StreamResultToYson(scan), "[[2]]");
        auto grouped = session.ExecuteQuery(
            "SELECT key, COUNT(*) AS n FROM `/Root/a` GROUP BY id % 2 AS key ORDER BY key;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(grouped.IsSuccess(), grouped.GetIssues().ToString());
        CompareYson(FormatResultSetYson(grouped.GetResultSet(0)), "[[[0];1u];[[1];1u]]");
        const auto nativeLogs = logs.Snapshot().substr(start);
        UNIT_ASSERT_C(nativeLogs.Contains("New YQL native execution contract built"), nativeLogs);
        UNIT_ASSERT_C(!nativeLogs.Contains("Legacy YQL graph compilation started"), nativeLogs);

        // Table information in the native contract must invalidate cached plans
        // after a schema change, including their cached result column metadata.
        const TString star = "SELECT * FROM `/Root/a` ORDER BY id;";
        for (size_t count : {2, 2, 3}) {
            if (count == 3) {
                auto alter = tableSession.ExecuteSchemeQuery("ALTER TABLE `/Root/a` ADD COLUMN extra String;").GetValueSync();
                UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());
            }
            auto result = session.ExecuteQuery(star, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).GetColumnsMeta().size(), count);
        }

        // Unsupported scalar semantics discovered after catalog loading must
        // restart legacy compilation without losing the loaded table metadata.
        const auto fallbackStart = logs.Snapshot().size();
        auto fallback = session.ExecuteQuery("SELECT TablePath() AS path FROM `/Root/b`;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(!fallback.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(fallback.GetIssues().ToString(), "YqlSelect unsupported: TablePath");
        UNIT_ASSERT_C(logs.Snapshot().substr(fallbackStart).Contains("Legacy YQL graph compilation started"), logs.Snapshot());
        auto structured = session.ExecuteQuery("SELECT (AsStruct(id AS k)).k AS id FROM `/Root/b`;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(structured.IsSuccess(), structured.GetIssues().ToString());
        CompareYson(FormatResultSetYson(structured.GetResultSet(0)), "[[2]]");
        auto multipleScan = kikimr.GetTableClient().StreamExecuteScanQuery("SELECT 1; SELECT 2;").GetValueSync();
        TString scanIssues;
        if (multipleScan.IsSuccess()) {
            auto part = multipleScan.ReadNext().GetValueSync();
            UNIT_ASSERT(!part.IsSuccess());
            scanIssues = part.GetIssues().ToString();
        } else {
            scanIssues = multipleScan.GetIssues().ToString();
        }
        UNIT_ASSERT_STRING_CONTAINS(scanIssues, "single result set");
        auto duplicate = session.ExecuteQuery("SELECT 1 AS x, 2 AS x;", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(!duplicate.IsSuccess());
        auto invalid = session.ExecuteQuery("PRAGMA YqlSelect = 'invalid'; SELECT id FROM `/Root/a`;",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(!invalid.IsSuccess());
        auto missing = session.ExecuteQuery("SELECT id FROM `/Root/absent`;", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT(!missing.IsSuccess());
        auto next = session.ExecuteQuery("SELECT id FROM `/Root/b` WHERE id = 2;", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(next.IsSuccess(), next.GetIssues().ToString());
        CompareYson(FormatResultSetYson(next.GetResultSet(0)), "[[2]]");
    }

    // Native catalog IO and semantic errors are exercised only with new RBO;
    // the old optimizer continues to use its original frontend diagnostics.
    Y_UNIT_TEST_TWIN(ResolvesNamesUsingLoadedMetadata, NewRbo) {
        NKikimrConfig::TAppConfig appConfig;
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRBO(NewRbo);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TCapturedLog logs(true);
        auto settings = TKikimrSettings(appConfig).SetWithSampleTables(false).SetLogCapture(logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        TKikimrRunner kikimr(settings);
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto scheme = tableSession.ExecuteSchemeQuery(
            "CREATE TABLE `/Root/names` (id Int64 NOT NULL, value String, amount Decimal(12,2), PRIMARY KEY(id));").GetValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto valid = session.ExecuteQuery(TString(NewRbo ? "PRAGMA YqlSelect = 'force'; " : "")
            + "SELECT n.id, n.value FROM `/Root/names` AS n WHERE n.id > 0 ORDER BY n.id;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(valid.IsSuccess(), valid.GetIssues().ToString());
        if constexpr (NewRbo) {
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            while (!logs.Snapshot().Contains("New YQL native execution contract built") && TInstant::Now() < deadline) {
                Sleep(TDuration::MilliSeconds(10));
            }
            UNIT_ASSERT_C(logs.Snapshot().Contains("New YQL name resolution succeeded"), logs.Snapshot());
            UNIT_ASSERT_C(logs.Snapshot().Contains("New YQL type annotation succeeded"), logs.Snapshot());
            UNIT_ASSERT_C(logs.Snapshot().Contains("New YQL native execution contract built"), logs.Snapshot());
        }

        auto params = TParamsBuilder().AddParam("$offset").Int64(3).Build().Build();
        auto parameterized = session.ExecuteQuery("SELECT id + $offset, amount FROM `/Root/names` LIMIT 5;",
            NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(parameterized.IsSuccess(), parameterized.GetIssues().ToString());

        auto badType = session.ExecuteQuery("SELECT n.id + n.value FROM `/Root/names` AS n;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!badType.IsSuccess());
        if constexpr (NewRbo) { UNIT_ASSERT_STRING_CONTAINS(badType.GetIssues().ToString(), "New YQL type annotation"); }

        auto outerJoin = session.ExecuteQuery("SELECT r.id FROM `/Root/names` AS l "
            "LEFT JOIN `/Root/names` AS r ON l.id = r.id;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(outerJoin.IsSuccess(), outerJoin.GetIssues().ToString());

        auto aggregate = session.ExecuteQuery("SELECT COUNT(*) FROM `/Root/names`;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(aggregate.IsSuccess(), aggregate.GetIssues().ToString());

        auto missing = session.ExecuteQuery("SELECT n.absent FROM `/Root/names` AS n;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!missing.IsSuccess());
        if constexpr (NewRbo) { UNIT_ASSERT_STRING_CONTAINS(missing.GetIssues().ToString(), "New YQL name resolution: Unknown column 'n.absent'"); }

        auto ambiguous = session.ExecuteQuery("SELECT id FROM `/Root/names` AS l JOIN `/Root/names` AS r ON l.id = r.id;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!ambiguous.IsSuccess());
        if constexpr (NewRbo) { UNIT_ASSERT_STRING_CONTAINS(ambiguous.GetIssues().ToString(), "Ambiguous column"); }

        // A failed binding must not contaminate the next compilation.
        auto next = session.ExecuteQuery("SELECT id FROM `/Root/names` WHERE id = 7;",
            NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(next.IsSuccess(), next.GetIssues().ToString());
    }

    // COUNT must return the same value through the direct aggregate path
    // with either optimizer, while malformed SQL must remain a diagnostic failure.
    Y_UNIT_TEST_TWIN(SelectAndSyntaxErrors, NewRbo) {
        for (bool enableNewParser : {false, true}) {
            NKikimrConfig::TAppConfig appConfig;
            auto* config = appConfig.MutableTableServiceConfig();
            config->SetEnableNewYqlParser(enableNewParser);
            config->SetEnableNewRBO(NewRbo);
            config->SetEnableFallbackOnRowTables(false);
            config->SetEnableFallbackOnDML(false);
            config->SetEnableFallbackOnMultipleStatements(false);
            config->SetEnableFallbackToYqlOptimizer(false);
            TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto tableClient = kikimr.GetTableClient();
            auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
            auto scheme = tableSession.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/t1` (a Int64 NOT NULL, PRIMARY KEY(a));").GetValueSync();
            UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());

            auto client = kikimr.GetQueryClient();
            auto session = client.GetSession().GetValueSync().GetSession();
            const auto before = GetNewRBOCompileCounters(kikimr);
            const TVector<TString> queries = {
                "SELECT COUNT(*) FROM `/Root/t1`;",
                "--!ansi_lexer\nSELECT COUNT(*) AS \"count\" FROM `/Root/t1`;",
            };
            for (const auto& query : queries) {
                auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[0u]]");
                UNIT_ASSERT(!HasOptimizerFallbackIssue(result.GetIssues()));
            }
            const auto after = GetNewRBOCompileCounters(kikimr);
            UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
            UNIT_ASSERT_VALUES_EQUAL(after.first - before.first, NewRbo ? queries.size() : 0);

            auto invalid = session.ExecuteQuery("SELECT (", NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT(!invalid.IsSuccess());
            UNIT_ASSERT(!invalid.GetIssues().Empty());
        }
    }


}

} // namespace NKikimr::NKqp
