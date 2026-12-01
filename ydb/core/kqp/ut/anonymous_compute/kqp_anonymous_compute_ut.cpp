#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

struct TRunSettings {
    bool Enabled = false;
    ui32 Workers = 0;
    ui32 Nodes = 1;
};

const TVector<TString>& Queries() {
    static const TVector<TString> queries = {
        // aggregation
        R"(
            SELECT Key % 10 AS K, COUNT(*) AS Cnt, SUM(Data) AS Total FROM `/Root/EightShard`
            GROUP BY Key % 10 ORDER BY K;
        )",
        // aggregation without keys
        R"(
            SELECT COUNT(*) AS Cnt, MIN(Key) AS MinKey, MAX(Key) AS MaxKey FROM `/Root/EightShard`;
        )",
        // hash join of two stages
        R"(
            $input = SELECT Key, Data FROM `/Root/EightShard`;
            SELECT a.Key AS Key, COUNT(*) AS Matches
            FROM $input AS a INNER JOIN $input AS b ON a.Data = b.Data
            WHERE b.Key >= 100
            GROUP BY a.Key ORDER BY Key;
        )",
        // sort + limit
        R"(
            SELECT Key, Text FROM `/Root/EightShard` ORDER BY Key DESC LIMIT 7;
        )",
    };
    return queries;
}

ui64 AnonymousRuns(TKikimrRunner& kikimr, ui32 nodes) {
    ui64 runs = 0;
    for (ui32 node = 0; node < nodes; ++node) {
        auto counters = GetServiceCounters(kikimr.GetTestServer().GetRuntime()->GetAppData(node).Counters, "kqp");
        runs += counters->GetCounter("AnonymousCompute/Runs", true)->Val();
    }
    return runs;
}

TKikimrSettings MakeSettings(const TRunSettings& run) {
    TKikimrSettings settings;
    settings.SetNodeCount(run.Nodes);
    auto* rm = settings.AppConfig.MutableTableServiceConfig()->MutableResourceManager();
    rm->SetEnableAnonymousComputeActors(run.Enabled);
    rm->SetAnonymousComputeActorsCount(run.Workers);
    return settings;
}

TVector<TString> Execute(const TRunSettings& run) {
    TKikimrRunner kikimr(MakeSettings(run));
    auto db = kikimr.GetQueryClient();

    TVector<TString> results;
    for (const auto& query : Queries()) {
        auto result = db.ExecuteQuery(query, TTxControl::NoTx(),
            TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(60))).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        results.push_back(FormatResultSetYson(result.GetResultSet(0)));
    }

    const ui64 runs = AnonymousRuns(kikimr, run.Nodes);
    if (run.Enabled) {
        UNIT_ASSERT_C(runs > 0, "no task was executed by the anonymous compute actors");
    } else {
        UNIT_ASSERT_VALUES_EQUAL(runs, 0);
    }
    return results;
}

TString ExecuteFailing(const TRunSettings& run) {
    TKikimrRunner kikimr(MakeSettings(run));
    auto db = kikimr.GetQueryClient();

    // the Ensure fails inside TaskRunner->Run(), with the flag on it's on a worker
    auto result = db.ExecuteQuery(R"(
            SELECT Ensure(K, K < 5, "anonymous compute failure") AS K FROM (
                SELECT Key % 10 AS K FROM `/Root/EightShard` GROUP BY Key % 10
            );
        )", TTxControl::NoTx(), TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(60))).ExtractValueSync();
    UNIT_ASSERT(!result.IsSuccess());
    UNIT_ASSERT_C(TString(result.GetIssues().ToString()).Contains("anonymous compute failure"), result.GetIssues().ToString());
    return TString(ToString(result.GetStatus()));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpAnonymousComputeActors) {
    Y_UNIT_TEST(SameResultsAsComputeActors) {
        const auto baseline = Execute({.Enabled = false});
        UNIT_ASSERT_VALUES_EQUAL(Execute({.Enabled = true}), baseline);
    }

    Y_UNIT_TEST(FewerWorkersThanTasks) {
        // one worker for all the tasks of the query: the queue unit is one Run(), so the pipeline can't deadlock
        const auto baseline = Execute({.Enabled = false});
        UNIT_ASSERT_VALUES_EQUAL(Execute({.Enabled = true, .Workers = 1}), baseline);
    }

    Y_UNIT_TEST(TwoNodes) {
        const auto baseline = Execute({.Enabled = false, .Nodes = 2});
        UNIT_ASSERT_VALUES_EQUAL(Execute({.Enabled = true, .Nodes = 2}), baseline);
    }

    Y_UNIT_TEST(RuntimeErrors) {
        const auto baseline = ExecuteFailing({.Enabled = false});
        UNIT_ASSERT_VALUES_EQUAL(ExecuteFailing({.Enabled = true}), baseline);
    }
}

} // namespace NKikimr::NKqp
