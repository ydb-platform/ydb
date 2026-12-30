#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>

#include <library/cpp/json/json_reader.h>
#include <util/string/split.h>
#include <util/system/datetime.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYqlTests;

void CheckNative(const TCapturedLog& logs, size_t start, const TString& traceId, bool success) {
    const TString tag = "TraceId: " + traceId + ", ";
    const auto deadline = TInstant::Now() + TDuration::Seconds(10);
    TString evidence;
    do {
        evidence.clear();
        TVector<TString> lines;
        Split(logs.Snapshot().substr(start), "\n", lines);
        for (const auto& line : lines) {
            if (line.Contains(tag)) { evidence += line + "\n"; }
        }
        UNIT_ASSERT_C(!evidence.Contains(" fallback:") && !evidence.Contains("Legacy YQL graph compilation started"), evidence);
        if (evidence.Contains(success ? "New YQL RBO lowering succeeded" : "New YQL pragma configuration started")) {
            return;
        }
        Sleep(TDuration::MilliSeconds(10));
    } while (TInstant::Now() < deadline);
    UNIT_FAIL("Missing native frontend evidence for " << traceId << "\n" << evidence);
}

const TString Join = "SELECT a.id, b.value FROM `/Root/a` AS a JOIN `/Root/b` AS b ON a.id = b.id;";

TKikimrSettings Settings(bool native, ui32 defaultLevel, TCapturedLog& logs, bool allowFallback = false) {
    NKikimrConfig::TAppConfig app;
    // The KQP proxy initializes YQL's filter during bootstrap, before the
    // runner applies LogSettings to the actor logger. Configure both filters.
    auto* yqlLog = app.MutableLogConfig()->AddEntry();
    yqlLog->SetComponent("KQP_YQL");
    yqlLog->SetLevel(NActors::NLog::PRI_INFO);
    auto* config = app.MutableTableServiceConfig();
    config->SetEnableNewYqlParser(native);
    config->SetEnableNewRBO(true);
    config->SetEnableFallbackOnRowTables(false);
    config->SetEnableFallbackOnDML(false);
    config->SetEnableFallbackToYqlOptimizer(allowFallback);
    config->SetEnableFallbackOnMultipleStatements(false);
    config->SetDefaultCostBasedOptimizationLevel(defaultLevel);
    config->SetCompileQueryCacheSize(0);
    auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(logs);
    settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
    settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
    return settings;
}

void CreateTables(TKikimrRunner& kikimr) {
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    const auto result = session.ExecuteSchemeQuery(
        "CREATE TABLE `/Root/a` (id Int64 NOT NULL, value String, PRIMARY KEY(id));"
        "CREATE TABLE `/Root/b` (id Int64 NOT NULL, value String, PRIMARY KEY(id));").GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

} // namespace

Y_UNIT_TEST_SUITE(KqpNewYqlOptimizerPragma) {
    // Compare both frontend paths and prove both directions of override. Follow
    // every request with an unmodified query to check session/config isolation.
    Y_UNIT_TEST_TWIN(CostBasedOptimizationLevel, Native) {
        for (const ui32 defaultLevel : {0u, 4u}) {
            TCapturedLog logs(true);
            TKikimrRunner kikimr(Settings(Native, defaultLevel, logs));
            CreateTables(kikimr);
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            ui32 request = 0;
            const auto check = [&](const TString& query, bool cbo) {
                const TString traceId = TStringBuilder() << "cbo-pragma-" << defaultLevel << '-' << ++request;
                const auto start = logs.Snapshot().size();
                const auto before = GetNewRBOCompileCounters(kikimr);
                const auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                    NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                        .TraceId(std::string(traceId))).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
                UNIT_ASSERT_C(result.GetStats() && result.GetStats()->GetPlan(), query);
                NJson::TJsonValue plan;
                NJson::ReadJsonTree(TString(*result.GetStats()->GetPlan()), &plan, true);
                const auto& stats = plan.GetMapSafe().at("SimplifiedPlan").GetMapSafe().at("OptimizerStats").GetMapSafe();
                UNIT_ASSERT_VALUES_EQUAL_C(stats.at("CBOTreesTotal").GetUIntegerSafe() > 0, cbo, query << "\n" << plan.GetStringRobust());
                if (!cbo) { UNIT_ASSERT_VALUES_EQUAL(stats.at("CBOTreesOptimized").GetUIntegerSafe(), 0); }
                const auto after = GetNewRBOCompileCounters(kikimr);
                UNIT_ASSERT_VALUES_EQUAL(after.first - before.first, 1);
                UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
                if (Native) { CheckNative(logs, start, traceId, true); }
            };
            const TVector<std::pair<TString, bool>> cases = {
                {"PRAGMA ydb.CostBasedOptimizationLevel = '0';", false},
                {"PRAGMA ydb.CostBasedOptimizationLevel = '4';", true},
                {"PRAGMA KiKiMr.Cost_Based_Optimization_Level('\\x30');", false},
                {"--!ansi_lexer\nPRAGMA \"ydb\".\"CostBasedOptimizationLevel\" = '4';", true},
                {"PRAGMA ydb.CostBasedOptimizationLevel = '4'; PRAGMA ydb.CostBasedOptimizationLevel = '0';", false},
                {"PRAGMA ydb.CostBasedOptimizationLevel = '0'; PRAGMA ydb.CostBasedOptimizationLevel = '4';", true},
                {"PRAGMA ydb.CostBasedOptimization = 'off';", false},
                {"PRAGMA kikimr.CostBasedOptimization = 'on';", true},
            };
            for (const auto& [pragma, cbo] : cases) {
                check(pragma + Join, cbo);
                check(Join, defaultLevel > 1);
            }
        }
    }

    Y_UNIT_TEST_TWIN(InvalidCostBasedOptimizationLevel, Native) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(Native, 4, logs));
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        ui32 request = 0;
        for (const TString value : {"'invalid'", "'-1'", "'4294967296'", "default", "''"}) {
            const TString traceId = TStringBuilder() << "invalid-cbo-pragma-" << ++request;
            const auto start = logs.Snapshot().size();
            const auto result = session.ExecuteQuery("PRAGMA ydb.CostBasedOptimizationLevel = " + value + ";" + Join,
                NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                    .TraceId(std::string(traceId))).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), value);
            TString issues = result.GetIssues().ToString();
            issues.to_lower();
            UNIT_ASSERT_STRING_CONTAINS(issues, "costbasedoptimizationlevel");
            if (Native) { CheckNative(logs, start, traceId, false); }
        }
    }

    Y_UNIT_TEST(MultilineOverridePlanner) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(true, 4, logs));
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto start = logs.Snapshot().size();
        const auto result = session.ExecuteQuery(R"(
            PRAGMA ydb.OverridePlanner = @@[
                {"stage": 0, "tasks": 2}
            ]@@;
            SELECT 1;
        )", NQuery::TTxControl::BeginTx().CommitTx(),
            NQuery::TExecuteQuerySettings().TraceId("multiline-planner")).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        CheckNative(logs, start, "multiline-planner", true);
    }

    Y_UNIT_TEST_TWIN(GenericProviderPragmas, Native) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(Native, 4, logs));
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const TVector<TString> pragmas = {
            "PRAGMA config.flags(\"DecimalCommonTypeConversionMode\", \"with_common_type_fixup\");",
            "PRAGMA config.flags('OptimizerFlags', 'FilterPushdown', 'AnotherFlag');",
            "PRAGMA config.flags('BlockEngine', 'disable');",
            "PRAGMA ydb.OptDisableTopSort = 'true'; PRAGMA kikimr.UseLlvm = 'false';",
            "PRAGMA ydb.HashJoinMode = 'grace';",
        };
        ui32 request = 0;
        for (const auto& pragma : pragmas) {
            const TString traceId = TStringBuilder() << "generic-pragma-" << ++request;
            const auto start = logs.Snapshot().size();
            const auto result = session.ExecuteQuery(pragma + Join, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                    .TraceId(std::string(traceId))).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), pragma << "\n" << result.GetIssues().ToString());
            if (Native) { CheckNative(logs, start, traceId, true); }
        }
    }

    Y_UNIT_TEST_TWIN(ForcedOptimizerFallbackPragma, Native) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(Native, 4, logs, true));
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto start = logs.Snapshot().size();
        const auto result = session.ExecuteQuery("PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; " + Join,
            NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        if (Native) {
            const auto evidence = logs.Snapshot().substr(start);
            UNIT_ASSERT_STRING_CONTAINS(evidence, "New YQL frontend fallback:");
            UNIT_ASSERT_STRING_CONTAINS(evidence, "Forced fallback to legacy optimizer");
            UNIT_ASSERT_STRING_CONTAINS(evidence, "Legacy YQL graph compilation started");
            UNIT_ASSERT_C(!evidence.Contains("New YQL RBO lowering succeeded"), evidence);
        }
    }

    Y_UNIT_TEST_TWIN(TableBindingsReusePlan, Native) {
        TCapturedLog logs(true);
        auto settings = Settings(Native, 0, logs);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        auto& config = *settings.AppConfig.MutableTableServiceConfig();
        config.SetCompileQueryCacheSize(10);
        config.MutableTableBindingsLimits()->SetMaxBytes(128);
        config.MutableTableBindingsLimits()->SetMaxEntries(1);
        TKikimrRunner kikimr(settings);
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto select = [&](const TVector<TString>& paths) {
            return session.ExecuteQuery(BindTables(paths) + "SELECT id FROM " + BoundTable(0),
                NQuery::TTxControl::BeginTx().CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic).TraceId("native-binding")).GetValueSync();
        };
        const auto start = logs.Snapshot().size();
        const auto cold = select({"/Root/a"});
        UNIT_ASSERT_C(cold.IsSuccess(), cold.GetIssues().ToString());
        UNIT_ASSERT(!cold.GetStats()->GetCompilation()->IsFromCache());
        if (Native) {
            CheckNative(logs, start, "native-binding", true);
        }
        const auto hit = select({"/Root/b"});
        UNIT_ASSERT_C(hit.IsSuccess(), hit.GetIssues().ToString());
        UNIT_ASSERT(hit.GetStats()->GetCompilation()->IsFromCache());

        // Same physical table and warm plan. The byte limit applies before path normalization.
        const auto oversized = select({"/Root/" + TString(128, '/') + "b"});
        UNIT_ASSERT(!oversized.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(oversized.GetIssues().ToString(), "exceed 128 bytes");
        const auto extra = select({"/Root/a", "/Root/b"});
        UNIT_ASSERT(!extra.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(extra.GetIssues().ToString(), "entry limit of 1");
    }

    Y_UNIT_TEST_TWIN(TableBindingsSurviveLateFallback, Native) {
        TCapturedLog logs(true);
        auto settings = Settings(Native, 4, logs);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        TKikimrRunner kikimr(settings);
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto start = logs.Snapshot().size();
        const auto result = session.ExecuteQuery(BindTables({"/Root/a"}) +
            "$x = RandomNumber(1); SELECT id FROM " + BoundTable(0), NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(TString(*result.GetStats()->GetPlan()), &plan, true);
        const auto& tables = plan["tables"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL_C(tables.size(), 1, plan);
        UNIT_ASSERT_VALUES_EQUAL_C(tables.front()["name"].GetStringSafe(), "/Root/a", plan);
        if (Native) {
            const auto evidence = logs.Snapshot().substr(start);
            UNIT_ASSERT_STRING_CONTAINS(evidence, "New YQL pragma configuration started");
            UNIT_ASSERT_STRING_CONTAINS(evidence, "Legacy YQL graph compilation started");
        }
    }

    Y_UNIT_TEST_TWIN(ProviderPragmasSurviveLateFallback, Native) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(Native, 4, logs));
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto start = logs.Snapshot().size();
        // Shared volatile calls request fallback during annotation, after the
        // native configuration pass has already applied all provider pragmas.
        const auto result = session.ExecuteQuery(
            "PRAGMA config.flags('DecimalCommonTypeConversionMode', 'without_common_type_fixup'); "
            "PRAGMA config.flags('DecimalCommonTypeConversionMode', 'with_common_type_fixup'); "
            "PRAGMA ydb.OptDisableTopSort = 'true'; "
            "$x = RandomNumber(1); SELECT 1;", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        if (Native) {
            const auto evidence = logs.Snapshot().substr(start);
            UNIT_ASSERT_STRING_CONTAINS(evidence, "New YQL pragma configuration started");
            UNIT_ASSERT_STRING_CONTAINS(evidence, "Legacy YQL graph compilation started");
        }
    }

    Y_UNIT_TEST_TWIN(InvalidProviderPragmas, Native) {
        TCapturedLog logs(true);
        TKikimrRunner kikimr(Settings(Native, 4, logs));
        CreateTables(kikimr);
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const TVector<std::pair<TString, TString>> cases = {
            {"PRAGMA ydb.TableBindings = 'invalid JSON';", "table bindings are disabled"},
            {"PRAGMA ydb.OptDisableTopSort = 'invalid';", "optdisabletopsort"},
            {"PRAGMA ydb.NoSuchSetting = 'true';", "nosuchsetting"},
            {"PRAGMA ydb.UseLlvm = 'true'; PRAGMA ydb.UseLlvm = default;", "cannot be reset to default"},
            {"PRAGMA config.flags('DecimalCommonTypeConversionMode', 'invalid');", "with_common_type_fixup"},
            {"PRAGMA config.flags('DecimalCommonTypeConversionMode');", "argument"},
            {"PRAGMA config.flags('Diagnostics');", "not allowed"},
        };
        ui32 request = 0;
        for (const auto& [pragma, error] : cases) {
            const TString traceId = TStringBuilder() << "invalid-provider-pragma-" << ++request;
            const auto start = logs.Snapshot().size();
            const auto result = session.ExecuteQuery(pragma + Join, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                    .TraceId(std::string(traceId))).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), pragma);
            TString issues = result.GetIssues().ToString();
            issues.to_lower();
            UNIT_ASSERT_STRING_CONTAINS(issues, error);
            if (Native) { CheckNative(logs, start, traceId, false); }
        }
    }
}

} // namespace NKikimr::NKqp
