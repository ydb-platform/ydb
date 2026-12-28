#include "rbo_plan_comparison.h"

#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/testing/common/env.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <util/stream/file.h>

namespace NKikimr::NKqp {
namespace {

TString ReadData(const TString& path) {
    return TIFStream(SRC_("data/" + path)).ReadAll();
}

TKikimrSettings CorpusSettings(bool native = false) {
    // Each runner reuses path IDs; column-shard schema caches are process-wide.
    NOlap::TSchemaCachesManager::DropCaches();
    NKikimrConfig::TAppConfig config;
    auto* tableService = config.MutableTableServiceConfig();
    tableService->SetEnableNewRBO(true);
    tableService->SetEnableNewYqlParser(native);
    // Whole-partition windows join rows to groups using null-safe partition keys.
    tableService->SetEnableWindowFunctionsV2(true);
    tableService->SetUseBlockHashJoin(true);
    tableService->SetEnableBlockHashJoinEqualNulls(true);
    tableService->SetEnableNewRboPreCboSnapshot(true);
    tableService->SetCompileQueryCacheSize(0);
    tableService->SetEnableFallbackOnRowTables(false);
    tableService->SetEnableFallbackOnDML(false);
    tableService->SetEnableFallbackOnMultipleStatements(false);
    // The prototype corpus includes frontend constructs that still use fallback.
    tableService->SetEnableFallbackToYqlOptimizer(true);
    tableService->SetAllowOlapDataQuery(true);
    tableService->SetCompileTimeoutMs(TDuration::Minutes(1).MilliSeconds());
    tableService->SetDefaultLangVer(NYql::GetMaxLangVersion());
    tableService->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    auto settings = TKikimrSettings(config).SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true).SetUseRealThreads(false);
    settings.FeatureFlags.SetEnableTablePgTypes(true);
    settings.FeatureFlags.SetDisablePgCompatibility(false);
    settings.FeatureFlags.SetEnableGeneratedStored(true);
    settings.FeatureFlags.SetEnableGeneratedVirtual(true);
    settings.FeatureFlags.SetEnableDefaultFromExpression(true);
    return settings;
}

class TExplainCaptureRunner {
    struct TRequest {
        std::shared_ptr<TPreCboPlanCapture> Capture = std::make_shared<TPreCboPlanCapture>();
        ui32 CompileRequests = 0;
    };
    struct TRouter {
        std::mutex Mutex;
        THashMap<TString, TRequest> Requests;
    };
    TKikimrRunner& Kikimr;
    std::shared_ptr<TRouter> Router = std::make_shared<TRouter>();
    TTestActorRuntime::TEventObserverHolder Observer;
    ui64 Sequence = 0;

public:
    explicit TExplainCaptureRunner(TKikimrRunner& kikimr)
        : Kikimr(kikimr)
        , Observer(kikimr.GetTestServer().GetRuntime()->AddObserver<TEvKqp::TEvCompileRequest>(
            [router = Router](TEvKqp::TEvCompileRequest::TPtr& event) {
                auto& request = *event->Get();
                if (!request.UserRequestContext) {
                    return;
                }
                std::lock_guard guard(router->Mutex);
                auto it = router->Requests.find(request.UserRequestContext->TraceId);
                if (it != router->Requests.end()) {
                    request.UserRequestContext->RBOPlanObserver = it->second.Capture;
                    ++it->second.CompileRequests;
                }
            }))
    {}

    struct TRun {
        TVector<TCapturedPlan> Plans;
        TString Error;
        TString Frontend;
        TString FallbackReason;
        ui32 CompileRequests = 0;
    };

    TRun Explain(NYdb::NQuery::TSession& session, const TString& query) {
        // Request IDs isolate foreground EXPLAINs from schema/background work.
        const TString traceId = TStringBuilder() << "parser-corpus/" << Sequence++;
        TRequest request;
        {
            std::lock_guard guard(Router->Mutex);
            Router->Requests.emplace(traceId, request);
        }
        auto result = Kikimr.RunCall([&] { return session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
                .TraceId(traceId)).GetValueSync(); });
        TRun run;
        if (!result.IsSuccess()) {
            run.Error = result.GetIssues().ToString();
        } else if (!result.GetStats() || !result.GetStats()->GetPlan() || result.GetStats()->GetPlan()->empty()) {
            run.Error = "Missing EXPLAIN plan";
        }
        {
            std::lock_guard guard(Router->Mutex);
            run.CompileRequests = Router->Requests.at(traceId).CompileRequests;
            Router->Requests.erase(traceId);
        }
        if (!run.CompileRequests) {
            run.Error += " No independent compilation observed";
        }
        run.Plans = request.Capture->GetPlans();
        run.Frontend = request.Capture->GetFrontend();
        run.FallbackReason = request.Capture->GetFallbackReason();
        return run;
    }
};

void ExplainQueries(const TString& name, const NJson::TJsonValue& fixture) {
    const bool nativeOnly = fixture.Has("native_only") && fixture["native_only"].GetBooleanSafe();
    TVector<TExplainCaptureRunner::TRun> results[2];
    // Use independent runners with identical schemas and opposite frontend flags.
    // Complete one runner before constructing the other: schema caches are process-wide.
    // Native-only fixtures exercise syntax unsupported by the legacy frontend.
    for (ui32 side = nativeOnly ? 1 : 0; side < 2; ++side) {
        TKikimrRunner kikimr(CorpusSettings(side == 1));
        auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const TString schemaPath = fixture["schema"].GetStringSafe();
        const TString schema = ReadData(schemaPath);
        if (!schema.empty()) {
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(schema, NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), schemaPath << ": " << result.GetIssues().ToString());
        }
        TExplainCaptureRunner runner(kikimr);
        for (const auto& entry : fixture["queries"].GetArraySafe()) {
            const TString path = entry["query"].GetStringSafe();
            Cerr << (side ? "Native" : "Legacy") << " pre-CBO compilation: " << path << Endl;
            results[side].push_back(runner.Explain(session, ReadData(path)));
        }
    }

    TString errors;
    NJson::TJsonValue coverage(NJson::JSON_ARRAY);
    ui32 matchedQueries = 0;
    ui32 nativeOnlyQueries = 0;
    ui32 comparedRoots = 0;
    size_t queryIndex = 0;
    for (const auto& entry : fixture["queries"].GetArraySafe()) {
        const TString path = entry["query"].GetStringSafe();
        Cerr << (nativeOnly ? "Checking native compilation for " : "Comparing pre-CBO RBO plans for ") << path << Endl;
        TExplainCaptureRunner::TRun runs[2] = {
            nativeOnly ? TExplainCaptureRunner::TRun{} : results[0][queryIndex], results[1][queryIndex]};
        ++queryIndex;
        if (nativeOnly) {
            if (runs[1].Frontend != "native") {
                runs[1].Error += " Native-only fixture used frontend fallback: " + runs[1].FallbackReason;
            }
            if (runs[1].Plans.empty()) {
                runs[1].Error += " Missing native pre-CBO capture";
            }
            for (const auto& plan : runs[1].Plans) {
                if (!plan.Snapshot) {
                    runs[1].Error += " Native pre-CBO serialization failed: " + plan.Error;
                }
            }
        }
        bool succeeded = true;
        for (ui32 side = nativeOnly ? 1 : 0; side < 2; ++side) {
            if (!runs[side].Error.empty()) {
                errors += TStringBuilder() << path << " (pipeline " << side << "): " << runs[side].Error << "\n";
                succeeded = false;
            }
        }
        auto comparison = nativeOnly ? TPlanComparison{} : ComparePreCboPlans(runs[0].Plans, runs[1].Plans);
        NJson::TJsonValue report(NJson::JSON_MAP);
        report["query"] = path;
        report["legacy_compilations"] = runs[0].CompileRequests;
        report["candidate_compilations"] = runs[1].CompileRequests;
        report["legacy_captures"] = runs[0].Plans.size();
        report["candidate_captures"] = runs[1].Plans.size();
        report["sources"] = entry["sources"];
        report["legacy_error"] = runs[0].Error;
        report["candidate_error"] = runs[1].Error;
        report["candidate_frontend"] = runs[1].Frontend;
        report["fallback_reason"] = runs[1].FallbackReason;
        report["compared_roots"] = comparison.ComparedRoots;
        report["gaps"] = comparison.Gaps;
        report["status"] = !succeeded ? "explain_failed" : nativeOnly ? "native_only" : !comparison.Mismatch.empty() ? "mismatch"
            : comparison.Gaps.GetArraySafe().empty() ? "matched"
            : comparison.ComparedRoots ? "partial" : "gap";
        comparedRoots += comparison.ComparedRoots;
        if (succeeded && comparison.Mismatch.empty() && runs[1].Frontend != "native") {
            report["status"] = "frontend_fallback";
        }
        matchedQueries += report["status"].GetStringSafe() == "matched";
        nativeOnlyQueries += report["status"].GetStringSafe() == "native_only";
        if (!comparison.Mismatch.empty()) {
            errors += path + ": " + comparison.Mismatch + "\n";
            report["mismatch"] = comparison.Mismatch;
            // Preserve both complete captures to diagnose the exact difference.
            report["legacy"] = DescribePreCboPlans(runs[0].Plans);
            report["candidate"] = DescribePreCboPlans(runs[1].Plans);
        }
        Cerr << path << ": " << report["status"].GetStringSafe()
             << ", compared roots=" << comparison.ComparedRoots
             << ", gaps=" << WriteJson(comparison.Gaps, false, true) << Endl;
        coverage.AppendValue(std::move(report));
    }
    GetOutputPath().MkDirs();
    const auto reportPath = GetOutputPath().Child(name + ".rbo-coverage.json");
    TOFStream(reportPath).Write(WriteJson(coverage, true, true));
    Cerr << "RBO comparison: " << matchedQueries << "/" << coverage.GetArraySafe().size()
         << " queries fully compared, " << comparedRoots << " roots, " << nativeOnlyQueries
         << " native-only queries; coverage: " << reportPath << Endl;
    UNIT_ASSERT_C(errors.empty(), errors);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPreCboPlanIntegration) {
    Y_UNIT_TEST(NativeAndLegacyPreCboPlans) {
        const TVector<TString> queries = {
            "SELECT k, v FROM `/Root/t` WHERE k = 1;",
            "SELECT k, v FROM `/Root/t` ORDER BY k LIMIT 10;",
            "SELECT v AS payload, k AS id FROM `/Root/t` ORDER BY id LIMIT 0 OFFSET 2;",
            "SELECT k + 1 AS next FROM `/Root/t` WHERE k > 0 ORDER BY v + 2 DESC LIMIT 5 OFFSET 1;",
            "SELECT k + 1 AS next FROM `/Root/t` ORDER BY v + 2, v + 3;",
            "SELECT CASE WHEN v > 2 THEN 1 WHEN v > 1 THEN 2 WHEN v > 0 THEN 3 ELSE 4 END FROM `/Root/t`;",
            "SELECT CASE v WHEN 1 THEN 10 WHEN 2 THEN 20 ELSE 30 END FROM `/Root/t`;",
            "SELECT k, SUM(v) AS total FROM `/Root/t` GROUP BY k;",
            "SELECT k, v, a, z, COUNT(*) AS n FROM `/Root/t` GROUP BY v + 1 AS z, v, k + 1 AS a, k;",
            "SELECT * FROM `/Root/t`;",
            "SELECT DISTINCT k AS x FROM `/Root/t` INTERSECT SELECT UNWRAP(CAST(k AS Int32)) AS x FROM `/Root/t`;",
            "PRAGMA YqlSelectAllowUnnamedGroupByExpr; SELECT k, k - 1, k - 2, COUNT(*) AS c FROM `/Root/t` GROUP BY k, k - 1, k - 2 ORDER BY c DESC LIMIT 10;",
            "SELECT l.k, r.k FROM (SELECT k FROM `/Root/t` WHERE k IN (SELECT k FROM `/Root/t` WHERE v > 0)) AS l CROSS JOIN (SELECT k FROM `/Root/t` WHERE k IN (SELECT k FROM `/Root/t` WHERE v > 0)) AS r;",
            "SELECT SUM(v) / SUM(k) AS ratio, k, GROUPING(k) AS g, RANK() OVER (PARTITION BY GROUPING(k) ORDER BY SUM(v) / SUM(k)) AS r FROM `/Root/t` GROUP BY ROLLUP(k) ORDER BY g, r LIMIT 10;",
            "SELECT DISTINCT k AS x FROM `/Root/t` UNION SELECT DISTINCT v AS x FROM `/Root/t`;",
            "$q = SELECT k, v, COUNT(*) AS n FROM `/Root/t` GROUP BY k, v; SELECT l.k, r.n FROM $q AS l JOIN $q AS r ON l.k = r.k;",
            "$q = SELECT k, v FROM `/Root/t`; SELECT l.k, r.k FROM (SELECT x.k FROM $q AS x) AS l JOIN (SELECT x.k + 1 AS k FROM $q AS x) AS r ON l.k = r.k;",
            "$u = (SELECT k AS z, v AS a, COUNT(*) AS n FROM `/Root/t` GROUP BY k, v UNION ALL SELECT k AS z, v AS a, COUNT(*) AS n FROM `/Root/t` GROUP BY k, v); SELECT l.z, r.a FROM $u AS l JOIN $u AS r ON l.z = r.z;",
            "SELECT l.k FROM `/Root/t` AS l WHERE l.v IN (SELECT r.v FROM `/Root/t` AS r WHERE r.k < l.k ORDER BY r.k DESC) ORDER BY l.k;",
            "SELECT l.s, r.s FROM (SELECT SUM(v) AS s FROM `/Root/t` HAVING SUM(v) > (SELECT MIN(v) FROM `/Root/t`)) AS l CROSS JOIN (SELECT SUM(v) AS s FROM `/Root/t` HAVING SUM(v) > (SELECT MIN(v) FROM `/Root/t`)) AS r;",
            "SELECT k, SUM(v) AS total, SUM(v) * 100 / SUM(SUM(v)) OVER (PARTITION BY k) AS ratio FROM `/Root/t` GROUP BY k ORDER BY k, ratio LIMIT 10;",
            "$input = SELECT COALESCE(k % 2, 0) AS g, v FROM `/Root/t`; SELECT COUNT(*) AS n FROM $input WHERE v >= 30 UNION ALL SELECT COUNT(*) AS n FROM $input ORDER BY n;",
            "SELECT k, SUM(v) OVER () AS total, MAX(k) OVER () AS largest, COUNT(*) OVER () AS n FROM `/Root/t` ORDER BY k;",
            "$input = (SELECT k, v FROM `/Root/t`); SELECT k FROM (SELECT k, v FROM $input UNION ALL SELECT k, v FROM $input) ORDER BY k LIMIT 2;",
            "INSERT INTO `/Root/t` (k) VALUES (10l) RETURNING *;",
            "REPLACE INTO `/Root/idx` (k,v) SELECT 10,20 RETURNING *;",
            "SELECT v FROM `/Root/t` WHERE k > 1 AND k < 9 AND v > 0;",
            "SELECT k FROM `/Root/t` WHERE k > 1 AND CAST(v AS String) LIKE '12%34';",
            "SELECT SUM(v), k FROM `/Root/t` GROUP BY k HAVING SUM(v) > 1 AND SUM(v) < 3 ORDER BY k;",
            "SELECT k, SUM(v) AS total, SUM(v) * 100 / SUM(SUM(v)) OVER () AS ratio FROM `/Root/t` GROUP BY k;",
            "SELECT l.s, r.s FROM (SELECT SUM(k) AS s FROM `/Root/t` WHERE v > 0) AS l CROSS JOIN (SELECT SUM(k) AS s FROM `/Root/t` WHERE v > 0) AS r;",
            "SELECT l.k, r.k FROM (SELECT k FROM `/Root/t`) AS l JOIN (SELECT k FROM `/Root/t`) AS r ON l.k = r.k;",
            "SELECT k, GROUPING(k) AS g, RANK() OVER (PARTITION BY GROUPING(k) ORDER BY SUM(v)) FROM `/Root/t` GROUP BY ROLLUP(k);",
            "SELECT k AS x, v AS y FROM `/Root/t` UNION ALL SELECT v AS y, k AS x FROM `/Root/t` WHERE k > 0;",
            "SELECT k AS x FROM `/Root/t` UNION ALL SELECT k AS x FROM `/Root/t` WHERE v > 0 UNION ALL SELECT v AS x FROM `/Root/t`;",
            "SELECT * FROM (SELECT k FROM `/Root/t` WHERE v > 0) AS l JOIN (SELECT k FROM `/Root/t` WHERE v < 0) AS r ON l.k = r.k;",
            "SELECT * FROM (SELECT v FROM `/Root/t` WHERE k > 0) AS l FULL JOIN (SELECT v FROM `/Root/t` WHERE k < 0) AS r ON l.v = r.v;",
            "SELECT l.k FROM `/Root/t` AS l CROSS JOIN `/Root/t` AS r;",
            "SELECT (k + 1) * (k + 1) FROM `/Root/t`;",
            "SELECT k FROM `/Root/t` WHERE CAST(v AS String) LIKE '12%34';",
            "SELECT k FROM `/Root/t` WHERE CAST(v AS String) LIKE '12_34%';",
            "SELECT k = 1 OR k = 2 OR k = 3 OR k = 4 FROM `/Root/t`;",
            "SELECT RandomUuid(k) == RandomUuid(k) FROM `/Root/t`;",
            "SELECT RandomUuid(k) == RandomUuid(v) FROM `/Root/t`;",
            "SELECT k FROM `/Root/t` UNION ALL SELECT k FROM `/Root/t`;",
            "DELETE FROM `/Root/t`;",
            "UPSERT INTO `/Root/t` (k, v) VALUES (1, 2);",
            "UPDATE `/Root/t` SET v = 2 WHERE k = 1;",
            "UPDATE `/Root/idx` SET v = 2 WHERE k = 1;",
            "UPSERT INTO `/Root/idx` (k, v) VALUES (1, 2);",
            "UPDATE `/Root/idx` ON (k, payload) VALUES (1, 2);",
            "UPDATE `/Root/idx` ON (k, v) VALUES (1, 2);",
            "INSERT OR REVERT INTO `/Root/idx` (k, v) VALUES (1, 2);",
            "UPDATE `/Root/idx` SET payload = 2 WHERE k = 1 RETURNING v, payload;",
            "DELETE FROM `/Root/idx` WHERE k = 1;",
            "DELETE FROM `/Root/idx` ON SELECT k, v FROM `/Root/t`;",
            "SELECT COUNT(*) FROM `/Root/t`;",
            "SELECT SUM(v) AS a, SUM(v) AS b, COUNT(v) AS c FROM `/Root/t`;",
            "SELECT SUM(k) + 1, v FROM `/Root/t` GROUP BY v ORDER BY v;",
            "SELECT SUM(k) FROM `/Root/t` HAVING SUM(v) > 0 ORDER BY SUM(k);",
            "SELECT v, COUNT(*) AS c FROM `/Root/t` GROUP BY v HAVING COUNT(*) > 1 ORDER BY v;",
            "SELECT v, SUM(k) AS total, RANK() OVER (ORDER BY SUM(k)) AS rank FROM `/Root/t` GROUP BY v;",
            "SELECT k, SUM(v) AS s, SUM(SUM(v)) OVER () AS total FROM `/Root/t` GROUP BY k HAVING SUM(v) > 10 ORDER BY k;",
            "SELECT k, SUM(v) + 1 AS s, RANK() OVER (ORDER BY k) AS rank FROM `/Root/t` GROUP BY k HAVING SUM(v) + 1 > 10;",
            "SELECT k FROM `/Root/t` WHERE v IS NOT NULL;",
            "SELECT k FROM (SELECT k FROM `/Root/t` ORDER BY v) LIMIT 2;",
            "SELECT k FROM `/Root/t` ORDER BY k LIMIT 1 + 2;",
            "SELECT k, SUM(v) OVER w AS total, MAX(v) OVER w AS largest FROM `/Root/t` WINDOW w AS (ORDER BY k);",
            "SELECT k, SUM(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total FROM `/Root/t`;"
        };
        TVector<TExplainCaptureRunner::TRun> results[2];
        for (ui32 side = 0; side < 2; ++side) {
            TKikimrRunner kikimr(CorpusSettings(side == 1));
            auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
                "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));"
                "CREATE TABLE `/Root/idx` (k Int64 NOT NULL, v Int64, payload Int64, "
                "INDEX by_v GLOBAL ON (v) COVER (payload), PRIMARY KEY(k));",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            TExplainCaptureRunner runner(kikimr);
            for (const auto& query : queries) {
                auto run = runner.Explain(session, query);
                UNIT_ASSERT_C(run.Error.empty(), query << ": " << run.Error);
                UNIT_ASSERT_VALUES_EQUAL_C(run.Frontend, side ? "native" : "legacy", run.FallbackReason);
                results[side].push_back(std::move(run));
            }
        }
        TVector<TString> mismatches;
        for (size_t i = 0; i < queries.size(); ++i) {
            const auto comparison = ComparePreCboPlans(results[0][i].Plans, results[1][i].Plans);
            UNIT_ASSERT_C(comparison.Gaps.GetArraySafe().empty(), WriteJson(comparison.Gaps));
            if (!comparison.Mismatch.empty()) {
                mismatches.push_back(TStringBuilder() << queries[i] << "\n" << comparison.Mismatch
                    << "\nlegacy: " << WriteJson(DescribePreCboPlans(results[0][i].Plans))
                    << "\nnative: " << WriteJson(DescribePreCboPlans(results[1][i].Plans)));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
            }
        }
        UNIT_ASSERT_C(mismatches.empty(), JoinSeq("\n\n", mismatches));
    }

    Y_UNIT_TEST(NativeFullJoinStarPreservesRightOnlyValues) {
        for (const bool native : {false, true}) {
            auto settings = CorpusSettings(native);
            settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
            TKikimrRunner kikimr(settings);
            auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
                "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            auto inserted = kikimr.RunCall([&] { return session.ExecuteQuery(
                "UPSERT INTO `/Root/t` (k, v) VALUES (1, 10), (-1, 20);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(
                "SELECT * FROM (SELECT v FROM `/Root/t` WHERE k > 0) AS l "
                "FULL JOIN (SELECT v FROM `/Root/t` WHERE k < 0) AS r ON l.v = r.v ORDER BY v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto rows = FormatResultSetYson(result.GetResultSet(0));
            Cerr << (native ? "Native" : "Legacy") << " full-join star rows: " << rows << Endl;
            if (native) {
                UNIT_ASSERT_VALUES_EQUAL(rows, "[[[10]];[[20]]]");
            }
        }
    }

    Y_UNIT_TEST(NativeNullableUnionAndWriteLimitSemantics) {
        for (const bool native : {false, true}) {
            auto settings = CorpusSettings(native);
            settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
            TKikimrRunner kikimr(settings);
            auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
                "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k)); "
                "CREATE TABLE `/Root/dst` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            auto inserted = kikimr.RunCall([&] { return session.ExecuteQuery(
                "UPSERT INTO `/Root/t` (k, v) VALUES (1, 30), (2, 20), (3, NULL);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            auto write = kikimr.RunCall([&] { return session.ExecuteQuery(
                "INSERT INTO `/Root/dst` (k, v) SELECT k, v FROM `/Root/t` WHERE v IS NOT NULL ORDER BY v LIMIT 1;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery("SELECT k, v FROM `/Root/dst`;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto rows = FormatResultSetYson(result.GetResultSet(0));
            Cerr << (native ? "Native" : "Legacy") << " INSERT ORDER BY LIMIT rows: " << rows << Endl;
            if (native) {
                UNIT_ASSERT_VALUES_EQUAL(rows, "[[2;[20]]]");
            }
            auto compound = kikimr.RunCall([&] { return session.ExecuteQuery(
                "SELECT k AS x FROM `/Root/t` WHERE k = 1 UNION ALL "
                "SELECT k AS x FROM `/Root/t` WHERE k = 2 UNION ALL "
                "SELECT v AS x FROM `/Root/t` WHERE k = 3 ORDER BY x;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(); });
            Cerr << (native ? "Native" : "Legacy") << " nullable UNION: "
                << (compound.IsSuccess() ? FormatResultSetYson(compound.GetResultSet(0)) : TString(compound.GetIssues().ToString())) << Endl;
            if (native) {
                UNIT_ASSERT_C(compound.IsSuccess(), compound.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(compound.GetResultSet(0)), "[[#];[[1]];[[2]]]");
            }
        }
    }

    Y_UNIT_TEST(NativeColumnAggregateCompiles) {
        auto settings = CorpusSettings(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(settings);
        auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
            "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k)) WITH (STORE = COLUMN);",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        TExplainCaptureRunner runner(kikimr);
        const auto run = runner.Explain(session,
            "SELECT k, SUM(v) AS total FROM `/Root/t` GROUP BY k;");
        UNIT_ASSERT_C(run.Error.empty(), run.Error);
        UNIT_ASSERT_VALUES_EQUAL_C(run.Frontend, "native", run.FallbackReason);
    }

    Y_UNIT_TEST(NativeHonorsConfiguredFallbackPolicies) {
        for (ui32 policy = 0; policy < 3; ++policy) {
            auto settings = CorpusSettings(true);
            auto* config = settings.AppConfig.MutableTableServiceConfig();
            config->SetEnableFallbackOnRowTables(policy == 0);
            config->SetEnableFallbackOnDML(policy == 1);
            config->SetEnableFallbackOnMultipleStatements(policy == 2);
            TKikimrRunner kikimr(settings);
            auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
                "CREATE TABLE `/Root/t` (k Int64 NOT NULL, PRIMARY KEY(k));",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            TExplainCaptureRunner runner(kikimr);
            const TString sql = policy == 0 ? "SELECT k FROM `/Root/t`;" : policy == 1
                ? "UPSERT INTO `/Root/t` (k) VALUES (1);" : "SELECT 1; SELECT 2;";
            const auto run = runner.Explain(session, sql);
            UNIT_ASSERT_C(run.Error.empty(), run.Error);
            UNIT_ASSERT_VALUES_EQUAL_C(run.Frontend, "fallback", sql);
            UNIT_ASSERT_C(!run.FallbackReason.empty(), sql);
        }
    }

    Y_UNIT_TEST(IndependentCompilationsAndChangedPlans) {
        TKikimrRunner kikimr(CorpusSettings());
        auto sessionResult = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync(); });
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto schema = kikimr.RunCall([&] { return session.ExecuteQuery(
            "CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync(); });
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
        TExplainCaptureRunner runner(kikimr);
        const auto explain = [&](const TString& query) {
            auto run = runner.Explain(session, query);
            UNIT_ASSERT_C(run.Error.empty(), run.Error);
            UNIT_ASSERT(run.CompileRequests > 0);
            UNIT_ASSERT(!run.Plans.empty());
            return run.Plans;
        };
        const TString query = "SELECT k, v FROM `/Root/t` WHERE k = 1;";
        const auto first = explain(query);
        const auto again = explain(query);
        auto equal = ComparePreCboPlans(first, again);
        UNIT_ASSERT_C(equal.Mismatch.empty(), equal.Mismatch);
        UNIT_ASSERT_C(equal.Gaps.GetArraySafe().empty(), WriteJson(equal.Gaps));
        UNIT_ASSERT_VALUES_EQUAL(equal.ComparedRoots, 1);
        for (const TString changed : {
                "SELECT k, v FROM `/Root/t` WHERE k = 2;",
                "SELECT v, k FROM `/Root/t` WHERE k = 1;",
                "SELECT k AS renamed, v FROM `/Root/t` WHERE k = 1;"}) {
            const auto different = ComparePreCboPlans(first, explain(changed));
            UNIT_ASSERT_C(different.Gaps.GetArraySafe().empty(), WriteJson(different.Gaps));
            UNIT_ASSERT_C(!different.Mismatch.empty(), changed);
        }
        const auto multi = explain(query + " SELECT v FROM `/Root/t`;");
        const auto multiAgain = explain(query + " SELECT v FROM `/Root/t`;");
        auto multiple = ComparePreCboPlans(multi, multiAgain);
        UNIT_ASSERT_C(multiple.Mismatch.empty(), multiple.Mismatch);
        UNIT_ASSERT_C(multiple.Gaps.GetArraySafe().empty(), WriteJson(multiple.Gaps));
        UNIT_ASSERT_VALUES_EQUAL(multiple.ComparedRoots, 2);
        UNIT_ASSERT(!ComparePreCboPlans(multi, explain(query + " SELECT k FROM `/Root/t`;")).Mismatch.empty());

        // A nested sort without a limit is removed by RBO before the cache
        // boundary. A top-level ORDER BY must survive at the same boundary.
        const auto countSorts = [&](const TString& sql) {
            const auto plans = explain(sql);
            const auto comparison = ComparePreCboPlans(plans, plans);
            UNIT_ASSERT_C(comparison.Gaps.GetArraySafe().empty(), WriteJson(comparison.Gaps));
            UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
            ui32 sorts = 0;
            for (const auto& plan : plans) {
                for (const auto& op : plan.Snapshot->GetOperators()) {
                    sorts += op.HasSort();
                }
            }
            return sorts;
        };
        UNIT_ASSERT_VALUES_EQUAL(countSorts("SELECT k, v FROM `/Root/t` ORDER BY v;"), 1);
        UNIT_ASSERT_VALUES_EQUAL(countSorts(
            "SELECT COUNT(*) AS n FROM (SELECT k, v FROM `/Root/t` ORDER BY v) AS s;"), 0);

        // Effects, windows and parameter sources were gaps in the semantic
        // exporter. They must be compared using the complete protobuf plans.
        for (const TString sql : {
                "UPSERT INTO `/Root/t` (k, v) VALUES (1, 2);",
                "SELECT k, SUM(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM `/Root/t`;",
                "DECLARE $rows AS List<Struct<k:Int64,v:Int64>>; SELECT k, v FROM AS_TABLE($rows);"}) {
            const auto plan = explain(sql);
            const auto repeated = ComparePreCboPlans(plan, explain(sql));
            UNIT_ASSERT_C(repeated.Mismatch.empty(), sql << ": " << repeated.Mismatch);
            UNIT_ASSERT_C(repeated.Gaps.GetArraySafe().empty(), sql << ": " << WriteJson(repeated.Gaps));
            UNIT_ASSERT_VALUES_EQUAL(repeated.ComparedRoots, 1);
        }

    }
}

Y_UNIT_TEST_SUITE(KqpParserCorpus) {
    // Register the file-based fixtures as independently filterable tests. Adding
    // a query to the manifest does not require editing or rebuilding the harness.
    struct TRegisterCorpus {
        TRegisterCorpus() {
            NJson::TJsonValue manifest;
            NJson::ReadJsonTree(ReadData("manifest.json"), &manifest, true);
            for (const auto& [name, fixture] : manifest.GetMapSafe()) {
                TCurrentTest::AddTest([name, fixture] {
                    return MakeHolder<NUnitTest::TBaseTestCase>(name.c_str(),
                        [name, fixture](NUnitTest::TTestContext&) { ExplainQueries(name, fixture); }, false);
                });
            }
        }
    };
    static const TRegisterCorpus RegisterCorpus;
}

} // namespace NKikimr::NKqp
