#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/common/kqp_replay_test_helpers.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/protos/kqp_replay.pb.h>

#include <ydb/library/aclib/aclib.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

void CompileQuery(TTestActorRuntime& runtime, const TString& sql) {
    const ui32 nodeIdx = 0;
    auto edgeActor = runtime.AllocateEdgeActor(nodeIdx);
    auto compileService = MakeKqpCompileServiceID(runtime.GetNodeId(nodeIdx));

    TKqpQuerySettings querySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
    TKqpQueryId queryId(
        TString(DefaultKikimrPublicClusterName),
        "/Root",
        /*databaseId*/ "",
        /*userSid*/ "root@builtin",
        sql,
        querySettings,
        /*paramTypes*/ nullptr,
        TGUCSettings{});

    TIntrusiveConstPtr<NACLib::TUserToken> userToken = new NACLib::TUserToken("root@builtin", {});

    runtime.Send(IEventHandle::Create(
        compileService,
        edgeActor,
        NActors::NewEvent<TEvKqp::TEvCompileRequest>(
            userToken,
            /*clientAddress*/ "",
            /*uid*/ Nothing(),
            TMaybe<TKqpQueryId>(std::move(queryId)),
            /*keepInCache*/ false,
            /*isQueryActionPrepare*/ false,
            /*deadline*/ TInstant::Max(),
            /*dbCounters*/ nullptr,
            /*gUCSettings*/ std::make_shared<TGUCSettings>(),
            /*applicationName*/ Nothing(),
            /*intrestedInResult*/ std::make_shared<std::atomic<bool>>(true),
            MakeIntrusive<TUserRequestContext>("replay-log-ut", "/Root", "replay-log-ut-session"))));

    // Huge timeout below is set just in case – no such waiting is expected
    const auto ev = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edgeActor, TDuration::Seconds(30));
    UNIT_ASSERT_C(ev, "Compile request timed out: " + sql);
    UNIT_ASSERT_C(ev->Get()->CompileResult, "CompileResult is null: " + sql);
}

void ExecuteSchemeQuery(TKikimrRunner& kikimr, const TString& query) {
    kikimr.RunCall([&] {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return true;
    });
}

void PrepareDataQuery(TKikimrRunner& kikimr, const TString& query) {
    kikimr.RunCall([&] {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.PrepareDataQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return true;
    });
}

void ExecuteQueryWithParams(TKikimrRunner& kikimr, const TString& query, const NYdb::TParams& params) {
    kikimr.RunCall([&] {
        auto result = kikimr.GetQueryClient()
            .ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params)
            .GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        return true;
    });
}

} // namespace

Y_UNIT_TEST_SUITE(KqpReplayLog) {
    Y_UNIT_TEST_TWIN(SensitiveQueriesAreNotWrittenToReplayLog, CompileCacheV2) {
        auto collected = std::make_shared<TVector<TString>>();
        auto replayFactory = std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected);

        const TString secretValue = "secret-value-rand-value-mf83ezDr7";

        const TString createTableQuery = "CREATE TABLE t (id Int32, PRIMARY KEY(id))";
        const TString createSecretQuery = TStringBuilder()
            << "CREATE SECRET s WITH (VALUE = '" << secretValue << "')";
        const TString alterSecretQuery = TStringBuilder()
            << "ALTER SECRET s WITH (VALUE = '" << secretValue << "')";
        const TString createSecretParamQuery = R"(
            DECLARE $value AS Utf8;
            CREATE SECRET s_param WITH (value = $value);
        )";
        const TString alterSecretParamQuery = R"(
            DECLARE $value AS Utf8;
            ALTER SECRET s_param WITH (value = $value);
        )";
        const TString selectQuery = "SELECT id FROM t";

        {
            TKikimrSettings settings;
            settings.SetUseRealThreads(false);
            settings.SetQueryReplayBackendFactory(replayFactory);
            settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);

            TKikimrRunner kikimr(settings);
            auto& runtime = *kikimr.GetTestServer().GetRuntime();

            ExecuteSchemeQuery(kikimr, createTableQuery);
            CompileQuery(runtime, createTableQuery);
            PrepareDataQuery(kikimr, selectQuery);

            CompileQuery(runtime, createSecretQuery);
            ExecuteSchemeQuery(kikimr, createSecretQuery);
            CompileQuery(runtime, alterSecretQuery);
            ExecuteSchemeQuery(kikimr, alterSecretQuery);

            ExecuteQueryWithParams(
                kikimr,
                createSecretParamQuery,
                NYdb::TParamsBuilder().AddParam("$value").Utf8(secretValue).Build().Build());
            ExecuteQueryWithParams(
                kikimr,
                alterSecretParamQuery,
                NYdb::TParamsBuilder().AddParam("$value").Utf8(secretValue).Build().Build());
        }

        bool sawCreate = false;
        bool sawSelect = false;
        for (const auto& message : *collected) {
            NKikimrKqp::TQueryReplay replay;
            UNIT_ASSERT(replay.ParseFromString(message));
            UNIT_ASSERT(replay.GetFormatVersion() == NKikimrKqp::TQueryReplay::V2);
            UNIT_ASSERT(!message.Contains(secretValue));
            UNIT_ASSERT(!replay.GetQueryText().Contains("SECRET"));
            sawCreate |= replay.GetQueryText().Contains(createTableQuery);
            if (replay.GetQueryText().Contains(selectQuery)) {
                sawSelect = true;
                UNIT_ASSERT(replay.TableMetadataSize() > 0);
                UNIT_ASSERT(replay.HasQueryPlan());
            }
        }
        UNIT_ASSERT(sawCreate);
        UNIT_ASSERT(sawSelect);
    }
}

} // namespace NKikimr::NKqp
