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

TKikimrSettings CorpusSettings() {
    // Each runner reuses path IDs; column-shard schema caches are process-wide.
    NOlap::TSchemaCachesManager::DropCaches();
    NKikimrConfig::TAppConfig config;
    auto* tableService = config.MutableTableServiceConfig();
    tableService->SetEnableNewRBO(true);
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
        return run;
    }
};

void ExplainQueries(const TString& name, const NJson::TJsonValue& fixture) {
    TKikimrRunner kikimr(CorpusSettings());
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

    TString errors;
    NJson::TJsonValue coverage(NJson::JSON_ARRAY);
    ui32 matchedQueries = 0;
    ui32 comparedRoots = 0;
    for (const auto& entry : fixture["queries"].GetArraySafe()) {
        const TString path = entry["query"].GetStringSafe();
        Cerr << "Comparing pre-CBO RBO plans for " << path << Endl;
        const TString query = ReadData(path);
        TExplainCaptureRunner::TRun runs[2];
        bool succeeded = true;
        for (ui32 side = 0; side < 2; ++side) {
            // Candidate currently mocks the new frontend with a fresh compilation
            // through the current pipeline. Keep this explicit replacement point.
            runs[side] = runner.Explain(session, query);
            if (!runs[side].Error.empty()) {
                errors += TStringBuilder() << path << " (pipeline " << side << "): " << runs[side].Error << "\n";
                succeeded = false;
            }
        }
        auto comparison = ComparePreCboPlans(runs[0].Plans, runs[1].Plans);
        NJson::TJsonValue report(NJson::JSON_MAP);
        report["query"] = path;
        report["legacy_compilations"] = runs[0].CompileRequests;
        report["candidate_compilations"] = runs[1].CompileRequests;
        report["sources"] = entry["sources"];
        report["compared_roots"] = comparison.ComparedRoots;
        report["gaps"] = comparison.Gaps;
        report["status"] = !succeeded ? "explain_failed" : !comparison.Mismatch.empty() ? "mismatch"
            : comparison.Gaps.GetArraySafe().empty() ? "matched"
            : comparison.ComparedRoots ? "partial" : "gap";
        comparedRoots += comparison.ComparedRoots;
        matchedQueries += report["status"].GetStringSafe() == "matched";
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
         << " queries fully compared, " << comparedRoots << " roots; coverage: " << reportPath << Endl;
    UNIT_ASSERT_C(errors.empty(), errors);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPreCboPlanIntegration) {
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
