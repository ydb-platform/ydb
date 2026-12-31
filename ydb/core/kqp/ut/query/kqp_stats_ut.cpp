#include <ydb/core/base/hive.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_stream_lookup_ut_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>

#include <cstdlib>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

NJson::TJsonValue GetLegacySimplifiedPlan(const TString& plan) {
    NYql::NDqProto::TDqExecutionStats executionStats;
    NJson::TJsonValue planJson;
    const auto planWithStats = AddExecStatsToTxPlan(plan, executionStats, false);
    UNIT_ASSERT_C(NJson::ReadJsonTree(planWithStats, &planJson, true), planWithStats);
    return planJson.GetMapSafe().at("SimplifiedPlan");
}

NJson::TJsonValue FindRequiredPlanNodeByKv(
    const NJson::TJsonValue& plan,
    const TString& key,
    const TString& value)
{
    auto node = FindPlanNodeByKv(plan, key, value);
    UNIT_ASSERT_C(node.IsDefined(), plan);
    return node;
}

void AssertCpuValues(
    const NJson::TJsonValue& node,
    double expectedSelfCpu,
    double expectedCpu,
    const NJson::TJsonValue& plan)
{
    UNIT_ASSERT_C(node.GetMapSafe().contains("A-SelfCpu"), plan);
    UNIT_ASSERT_C(node.GetMapSafe().contains("A-Cpu"), plan);
    UNIT_ASSERT_VALUES_EQUAL_C(node.GetMapSafe().at("A-SelfCpu").GetDoubleSafe(), expectedSelfCpu, plan);
    UNIT_ASSERT_VALUES_EQUAL_C(node.GetMapSafe().at("A-Cpu").GetDoubleSafe(), expectedCpu, plan);
}

void AssertNoCpuValues(const NJson::TJsonValue& node, const NJson::TJsonValue& plan) {
    UNIT_ASSERT_C(FindPlanNodes(node, "A-SelfCpu").empty(), plan);
    UNIT_ASSERT_C(FindPlanNodes(node, "A-Cpu").empty(), plan);
}

struct TReturningRun {
    NYdb::NQuery::TExecuteQueryResult Result;
    NJson::TJsonValue Plan;
};

TReturningRun RunReturningQuery(NYdb::NQuery::TQueryClient& client, const TString& query, ui64 expectedRows) {
    auto settings = NYdb::NQuery::TExecuteQuerySettings()
        .StatsMode(NYdb::NQuery::EStatsMode::Full);

    auto result = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    // RETURNING must actually return the written rows.
    const auto& resultSets = result.GetResultSets();
    UNIT_ASSERT_VALUES_EQUAL(resultSets.size(), 1);
    NYdb::TResultSetParser parser(resultSets[0]);
    UNIT_ASSERT_VALUES_EQUAL(parser.RowsCount(), expectedRows);

    UNIT_ASSERT(result.GetStats());
    UNIT_ASSERT(result.GetStats()->GetPlan());

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
    UNIT_ASSERT(ValidatePlanNodeIds(plan));

    return {std::move(result), std::move(plan)};
}

void AssertReturningSinkNode(const NJson::TJsonValue& plan, bool useStreamIndex) {
    UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Node Type", "ReturningSink"), useStreamIndex ? 1 : 0);
    UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Node Type", "Sink"), useStreamIndex ? 0 : 1);
}

void AssertSingleOperatorName(const NJson::TJsonValue& plan, const TString& opName) {
    UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Name", opName), 1);
}

Y_UNIT_TEST_SUITE(KqpStats) {

// A miss is reported once per query lookup, before the request is queued.
// Recompile and SPLIT requests are not lookups.
Y_UNIT_TEST_TWIN(CompilationCacheHitMissCounters, CompileCacheV2) {
    auto settings = TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false).SetDisablePgCompatibility(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetEnableCreateTableAs(true);
    config->SetEnableDataShardCreateTableAs(true);
    TKikimrRunner kikimr(settings);
    // The compile service is registered during the KQP proxy bootstrap; a session is the readiness barrier.
    UNIT_ASSERT(kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().IsSuccess(); }));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto counters = runtime.GetAppData().Counters->FindSubgroup("counters", "ydb");
    UNIT_ASSERT(counters);
    const auto hits = counters->FindNamedCounter("name", "table.query.compilation.cache_hits");
    const auto misses = counters->FindNamedCounter("name", "table.query.compilation.cache_misses");
    UNIT_ASSERT(hits && misses);
    ui64 expectedHits = hits->Val();
    ui64 expectedMisses = misses->Val();
    auto check = [&](ui64 newHits, ui64 newMisses) {
        UNIT_ASSERT_VALUES_EQUAL(hits->Val(), expectedHits += newHits);
        UNIT_ASSERT_VALUES_EQUAL(misses->Val(), expectedMisses += newMisses);
    };

    const auto edge = runtime.AllocateEdgeActor();
    const auto service = MakeKqpCompileServiceID(runtime.GetNodeId());
    TIntrusiveConstPtr<NACLib::TUserToken> token = new NACLib::TUserToken("root@builtin", {});
    auto context = MakeIntrusive<TUserRequestContext>("cache-counters", "/Root", "cache-counters");
    auto gucSettings = std::make_shared<TGUCSettings>();
    // The CTAS rewrite dereferences the temp tables state of the session.
    auto tempTables = std::make_shared<TKqpTempTablesState>();
    tempTables->Database = "/Root";
    tempTables->TempDirName = "cache-counters-session";
    auto send = [&](const TString& text, NKikimrKqp::EQueryType type = NKikimrKqp::QUERY_TYPE_SQL_DML,
                    bool split = false, TInstant deadline = TInstant::Max()) {
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", text,
            TKqpQuerySettings(type), nullptr, *gucSettings);
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(
            token, "", Nothing(), std::move(query), true, false, deadline, nullptr, gucSettings,
            Nothing(), std::make_shared<std::atomic<bool>>(true), context, NLWTrace::TOrbit(), tempTables, false, split)));
    };
    auto receive = [&](TMaybe<Ydb::StatusIds::StatusCode> status = Ydb::StatusIds::SUCCESS) {
        auto response = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        if (status) {
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->CompileResult->Status, *status, response->Get()->CompileResult->Issues.ToString());
        }
        return response;
    };

    // Text lookup: a miss, then a hit.
    const TString text = Q1_("SELECT 42 AS cache_counter;");
    send(text);
    const TString uid = receive()->Get()->CompileResult->Uid;
    check(0, 1);
    send(text);
    UNIT_ASSERT(receive()->Get()->Stats.FromCache);
    check(1, 0);

    // Different SQL text requires a separate compilation, even when its AST is identical.
    send(Q1_("select 42 as cache_counter;"));
    UNIT_ASSERT(!receive()->Get()->Stats.FromCache);
    check(0, 1);

    // Recompile bypasses the cache and is neither a hit nor a miss.
    auto recompile = [&](const TMaybe<TKqpQueryId>& query, bool disablePgCompatibility) {
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvRecompileRequest>(token, "", uid, query, false,
            TInstant::Max(), nullptr, gucSettings, Nothing(), std::make_shared<std::atomic<bool>>(true), context,
            NLWTrace::TOrbit(), nullptr, false, nullptr, nullptr, false, false, disablePgCompatibility)));
        auto response = receive();
        const auto& result = *response->Get()->CompileResult;
        UNIT_ASSERT(!response->Get()->Stats.FromCache);
        UNIT_ASSERT_VALUES_EQUAL(result.Uid, uid);
        UNIT_ASSERT(result.Query);
        UNIT_ASSERT_VALUES_EQUAL(result.Query->DisablePgCompatibility(), disablePgCompatibility);
        check(0, 0);
    };
    recompile(Nothing(), true);
    auto& appData = runtime.GetAppData();
    NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
    flags.SetDisablePgCompatibility(false);
    appData.UpdateRuntimeFlags(flags);
    send(text);
    const TString textUid = receive()->Get()->CompileResult->Uid;
    UNIT_ASSERT_UNEQUAL(textUid, uid);
    check(0, 1);

    TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", text,
        TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, *gucSettings);
    query->SetDisablePgCompatibility(true);
    flags.SetDisablePgCompatibility(true);
    appData.UpdateRuntimeFlags(flags);
    auto sendByUid = [&](const TString& cachedUid) {
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(token, "", cachedUid, Nothing(), true, false,
            TInstant::Max(), nullptr, gucSettings, Nothing(), std::make_shared<std::atomic<bool>>(true), context)));
    };
    {
        const auto serviceActor = runtime.GetLocalServiceId(service);
        const auto forceUncacheable = runtime.AddObserver<TEvKqp::TEvCompileResponse>(
            [&](TEvKqp::TEvCompileResponse::TPtr& ev) {
                const auto& result = ev->Get()->CompileResult;
                if (ev->Recipient == serviceActor && result->Uid == uid) {
                    std::const_pointer_cast<TKqpCompileResult>(result)->AllowCache = false;
                }
            });
        recompile(query, false);
    }
    sendByUid(uid);
    const auto oldModeHit = receive();
    UNIT_ASSERT(oldModeHit->Get()->Stats.FromCache);
    UNIT_ASSERT_VALUES_EQUAL(oldModeHit->Get()->CompileResult->Uid, uid);
    check(1, 0);

    recompile(query, false);

    flags.SetDisablePgCompatibility(false);
    appData.UpdateRuntimeFlags(flags);
    send(text);
    const auto textHit = receive();
    UNIT_ASSERT(textHit->Get()->Stats.FromCache);
    UNIT_ASSERT_VALUES_EQUAL(textHit->Get()->CompileResult->Uid, textUid);
    check(1, 0);

    for (const auto& cachedUid : { uid, textUid }) {
        sendByUid(cachedUid);
        const auto uidHit = receive();
        UNIT_ASSERT(uidHit->Get()->Stats.FromCache);
        UNIT_ASSERT_VALUES_EQUAL(uidHit->Get()->CompileResult->Uid, cachedUid);
        check(1, 0);
    }

    flags.SetDisablePgCompatibility(true);
    appData.UpdateRuntimeFlags(flags);
    recompile(Nothing(), true);

    // NeedToSplit is an ordinary miss; the follow-up SPLIT request is not a lookup.
    // A NeedToSplit reply carries no success status, the session actor checks the flag first.
    const TString ctas = "CREATE TABLE `/Root/CacheCounterCtas` (PRIMARY KEY (Key)) WITH (STORE = ROW) AS SELECT 1u AS Key;";
    send(ctas, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
    const auto ctasResult = receive(Nothing())->Get()->CompileResult;
    UNIT_ASSERT(ctasResult->NeedToSplit);
    check(0, 1);
    send(ctas, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY, true);
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqp::TEvSplitResponse>(edge, TDuration::Seconds(30)));
    check(0, 0);

    // The miss is reported at lookup time, so a request that then times out in the queue still counts.
    send(Q1_("SELECT 43 AS cache_counter;"), NKikimrKqp::QUERY_TYPE_SQL_DML, false, TInstant::MicroSeconds(1));
    receive(Ydb::StatusIds::TIMEOUT);
    check(0, 1);
}

namespace {

class TPreparedCompileCacheTest {
    static TKikimrSettings MakeSettings(ui32 cacheSize, bool compileCacheV2) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetWithSampleTables(false).SetDisablePgCompatibility(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(compileCacheV2);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetCompileQueryCacheSize(cacheSize);
        config->SetCompileMaxActiveRequests(2);
        return settings;
    }

    TKikimrRunner Kikimr;

public:
    TPreparedCompileCacheTest(ui32 cacheSize, bool compileCacheV2)
        : Kikimr(MakeSettings(cacheSize, compileCacheV2))
        , Runtime(*Kikimr.GetTestServer().GetRuntime())
        , Service(MakeKqpCompileServiceID(Runtime.GetNodeId()))
        , Edge(Runtime.AllocateEdgeActor())
    {
        UNIT_ASSERT(Kikimr.RunCall([&] { return Kikimr.GetQueryClient().GetSession().GetValueSync().IsSuccess(); }));
    }

    void DisablePgCompatibility() {
        auto& appData = Runtime.GetAppData();
        NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
        flags.SetDisablePgCompatibility(true);
        appData.UpdateRuntimeFlags(flags);
    }

    void Prepare(const TActorId& sender, const TString& text) {
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", text,
            TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, *GucSettings);
        Send(sender, NActors::NewEvent<TEvKqp::TEvCompileRequest>(Token, "", Nothing(), std::move(query), true, true,
            TInstant::Max(), nullptr, GucSettings, Nothing(), std::make_shared<std::atomic<bool>>(true), Context));
    }

    void CompileByUid(const TString& uid) {
        Send(Edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(Token, "", uid, Nothing(), true, false,
            TInstant::Max(), nullptr, GucSettings, Nothing(), std::make_shared<std::atomic<bool>>(true), Context));
    }

    void Recompile(const TActorId& sender, const TString& uid) {
        Send(sender, NActors::NewEvent<TEvKqp::TEvRecompileRequest>(Token, "", uid, Nothing(), false,
            TInstant::Max(), nullptr, GucSettings, Nothing(), std::make_shared<std::atomic<bool>>(true), Context));
    }

    void Invalidate(const TEvKqp::TEvCompileResponse& response) {
        Send(Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            response.CompileResult->Uid, response.Reuse.InvalidationToken(response.CompileResult), nullptr));
    }

    TEvKqp::TEvCompileResponse::TPtr Receive(const TActorId& recipient, Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS) {
        auto response = Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(recipient, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        const auto& result = *response->Get()->CompileResult;
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status, expected, result.Issues.ToString());
        return response;
    }

    TTestActorRuntime& Runtime;
    const TActorId Service;
    const TActorId Edge;

private:
    void Send(const TActorId& sender, NActors::IEventBase* event) {
        Runtime.Send(IEventHandle::Create(Service, sender, event));
    }

    TIntrusiveConstPtr<NACLib::TUserToken> Token = new NACLib::TUserToken("root@builtin", {});
    const TIntrusivePtr<TUserRequestContext> Context = MakeIntrusive<TUserRequestContext>("prepared-cache", "/Root", "prepared-cache");
    const std::shared_ptr<TGUCSettings> GucSettings = std::make_shared<TGUCSettings>();
};

} // anonymous namespace

Y_UNIT_TEST_TWIN(QueuedPrepareAfterRevalidationTargetEvicted, CompileCacheV2) {
    TPreparedCompileCacheTest cache(1, CompileCacheV2);
    const TString text = "SELECT 42 AS prepared_cache;";
    cache.Prepare(cache.Edge, text);
    const TString oldUid = cache.Receive(cache.Edge)->Get()->CompileResult->Uid;

    cache.DisablePgCompatibility();
    const auto serviceActor = cache.Runtime.GetLocalServiceId(cache.Service);
    NActors::TBlockEvents<TEvKqp::TEvCompileResponse> blocked(cache.Runtime, [&](const auto& ev) {
        return ev->GetRecipientRewrite() == serviceActor && ev->Get()->CompileResult->Uid == oldUid;
    });
    cache.CompileByUid(oldUid);
    cache.Runtime.WaitFor("PG revalidation response", [&] { return !blocked.empty(); }, TDuration::Seconds(30));

    const auto waiter = cache.Runtime.AllocateEdgeActor();
    const auto unrelated = cache.Runtime.AllocateEdgeActor();
    cache.Prepare(waiter, text);
    cache.Prepare(unrelated, "SELECT 43 AS prepared_cache;");
    cache.Receive(unrelated);
    cache.CompileByUid(oldUid);
    cache.Receive(cache.Edge, Ydb::StatusIds::NOT_FOUND);

    blocked.Stop().Unblock();
    UNIT_ASSERT_VALUES_EQUAL(cache.Receive(cache.Edge)->Get()->CompileResult->Uid, oldUid);
    const TString preparedUid = cache.Receive(waiter)->Get()->CompileResult->Uid;
    cache.CompileByUid(preparedUid);
    UNIT_ASSERT(cache.Receive(cache.Edge)->Get()->Stats.FromCache);
}

Y_UNIT_TEST_TWIN(ConcurrentRecompilesPreservePreparedUids, CompileCacheV2) {
    TPreparedCompileCacheTest cache(4, CompileCacheV2);
    const TString text = "SELECT 42 AS prepared_cache;";
    cache.Prepare(cache.Edge, text);
    const TString firstUid = cache.Receive(cache.Edge)->Get()->CompileResult->Uid;

    cache.DisablePgCompatibility();
    cache.Prepare(cache.Edge, text);
    const auto second = cache.Receive(cache.Edge)->Get()->CompileResult;
    UNIT_ASSERT_UNEQUAL(second->Uid, firstUid);
    cache.CompileByUid(firstUid);
    const auto first = cache.Receive(cache.Edge)->Get()->CompileResult;
    UNIT_ASSERT_VALUES_EQUAL(first->Uid, firstUid);
    UNIT_ASSERT(*first->Query == *second->Query);

    const auto serviceActor = cache.Runtime.GetLocalServiceId(cache.Service);
    NActors::TBlockEvents<TEvKqp::TEvCompileResponse> blocked(cache.Runtime, [&](const auto& ev) {
        return ev->GetRecipientRewrite() == serviceActor && ev->Get()->CompileResult->Uid == firstUid;
    });
    cache.Recompile(cache.Edge, firstUid);
    cache.Runtime.WaitFor("first schema recompile response", [&] { return !blocked.empty(); }, TDuration::Seconds(30));

    const auto waiter = cache.Runtime.AllocateEdgeActor();
    const auto unrelated = cache.Runtime.AllocateEdgeActor();
    cache.Recompile(waiter, second->Uid);
    cache.Prepare(unrelated, "SELECT 43 AS prepared_cache;");
    cache.Receive(unrelated); // The service has enqueued the second recompile while the first is still active.

    blocked.Stop().Unblock();
    const auto firstRecompile = cache.Receive(cache.Edge)->Get()->CompileResult;
    const auto secondRecompile = cache.Receive(waiter)->Get()->CompileResult;
    UNIT_ASSERT_VALUES_EQUAL(firstRecompile->Uid, firstUid);
    UNIT_ASSERT_VALUES_EQUAL(secondRecompile->Uid, second->Uid);
    for (const auto& plan : {firstRecompile, secondRecompile}) {
        cache.CompileByUid(plan->Uid);
        const auto hit = cache.Receive(cache.Edge);
        UNIT_ASSERT(hit->Get()->Stats.FromCache);
        UNIT_ASSERT(hit->Get()->CompileResult == plan);
    }
}

Y_UNIT_TEST_TWIN(LateInvalidationPreservesReplacementPreparedPlan, CompileCacheV2) {
    TPreparedCompileCacheTest cache(1, CompileCacheV2);
    cache.Prepare(cache.Edge, "SELECT 42 AS prepared_cache;");
    const auto original = cache.Receive(cache.Edge);
    const auto oldPlan = original->Get()->CompileResult;

    cache.DisablePgCompatibility();
    cache.CompileByUid(oldPlan->Uid);
    const auto fresh = cache.Receive(cache.Edge);
    const auto replacement = fresh->Get()->CompileResult;
    UNIT_ASSERT_VALUES_EQUAL(replacement->Uid, oldPlan->Uid);
    UNIT_ASSERT(replacement != oldPlan);

    cache.Invalidate(*original->Get());
    cache.CompileByUid(replacement->Uid);
    const auto hit = cache.Receive(cache.Edge);
    UNIT_ASSERT(hit->Get()->Stats.FromCache);
    UNIT_ASSERT(hit->Get()->CompileResult == replacement);

    cache.Invalidate(*fresh->Get());
    cache.CompileByUid(replacement->Uid);
    cache.Receive(cache.Edge, Ydb::StatusIds::NOT_FOUND);
}

Y_UNIT_TEST_TWIN(PathAliasesInvalidateCompilationCache, CompileCacheV2) {
    auto settings = TKikimrSettings().SetUseRealThreads(false);
    settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    auto* rule = settings.AppConfig.MutableResourcePathPrefixMapping()->AddRules();
    rule->SetSrc("/Alias");
    rule->SetDst("/Root");
    TKikimrRunner kikimr(settings);
    UNIT_ASSERT(kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().IsSuccess(); }));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto edge = runtime.AllocateEdgeActor();
    const auto service = MakeKqpCompileServiceID(runtime.GetNodeId());
    TIntrusiveConstPtr<NACLib::TUserToken> token = new NACLib::TUserToken("root@builtin", {});
    auto context = MakeIntrusive<TUserRequestContext>("path-aliases", "/Root", "path-aliases");
    auto gucSettings = std::make_shared<TGUCSettings>();
    auto compile = [&](const TString& expectedPath, bool fromCache) {
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin",
            "SELECT Key FROM `/Alias/KeyValue`;", TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, *gucSettings);
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(
            token, "", Nothing(), std::move(query), true, false, TInstant::Max(), nullptr, gucSettings,
            Nothing(), std::make_shared<std::atomic<bool>>(true), context)));
        auto response = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        const auto& result = *response->Get()->CompileResult;
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Stats.FromCache, fromCache);
        if (expectedPath.empty()) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::SCHEME_ERROR, result.Issues.ToString());
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::SUCCESS, result.Issues.ToString());
            UNIT_ASSERT(result.PreparedQuery);
            const auto& tables = result.PreparedQuery->GetQueryTables();
            UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tables.front().Path, expectedPath);
        }
    };
    auto update = [&](std::shared_ptr<const NPathAliasing::TPathNormalizer> normalizer) {
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *notification->Record.MutableConfig()->MutableTableServiceConfig() = *config;
        notification->PathNormalizer = std::move(normalizer);
        runtime.Send(new IEventHandle(service, edge, notification.Release()));
        UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(30)));
    };

    compile("/Root/KeyValue", false);
    compile("/Root/KeyValue", true);
    rule->SetSrc("/Alias/KeyValue");
    rule->SetDst("/Root/TwoShard");
    const auto normalizer = std::make_shared<const NPathAliasing::TPathNormalizer>(settings.AppConfig.GetResourcePathPrefixMapping());
    update(normalizer);
    compile("/Root/TwoShard", false);
    compile("/Root/TwoShard", true);
    update(normalizer);
    compile("/Root/TwoShard", true);
    update(nullptr);
    compile("", false);
}

// A compilation that was in flight during a cache-invalidating config change
// must not land in the cleared cache: its result is compiled with the old config.
Y_UNIT_TEST_TWIN(InFlightCompileResultDroppedFromCacheOnConfigChange, CompileCacheV2) {
    auto settings = TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false);
    settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
    TKikimrRunner kikimr(settings);
    UNIT_ASSERT(kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().IsSuccess(); }));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();

    const auto edge = runtime.AllocateEdgeActor();
    const auto service = MakeKqpCompileServiceID(runtime.GetNodeId(0));
    const auto serviceActor = runtime.GetLocalServiceId(service);
    TIntrusiveConstPtr<NACLib::TUserToken> token = new NACLib::TUserToken("root@builtin", {});
    auto context = MakeIntrusive<TUserRequestContext>("stale-generation", "/Root", "stale-generation");
    auto gucSettings = std::make_shared<TGUCSettings>();

    auto makeQuery = [&](const TString& text) {
        return TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin",
            text, TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, *gucSettings);
    };
    auto send = [&](const TString& text, bool prepare = false, TInstant deadline = TInstant::Max()) {
        TMaybe<TKqpQueryId> query = makeQuery(text);
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(
            token, "", Nothing(), std::move(query), true, prepare, deadline, nullptr, gucSettings,
            Nothing(), std::make_shared<std::atomic<bool>>(true), context)));
    };
    auto recompile = [&](const TString& uid) {
        runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvRecompileRequest>(
            token, "", uid, Nothing(), /*isQueryActionPrepare=*/false, TInstant::Max(), nullptr, gucSettings,
            Nothing(), std::make_shared<std::atomic<bool>>(true), context)));
    };
    auto receive = [&](bool fromCache) {
        auto response = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->CompileResult->Status, Ydb::StatusIds::SUCCESS,
            response->Get()->CompileResult->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Stats.FromCache, fromCache);
        return response;
    };

    ui64 configDelta = 0;
    auto invalidateCache = [&] {
        NKikimrConfig::TTableServiceConfig newConfig = settings.AppConfig.GetTableServiceConfig();
        newConfig.MutableResourceManager()->SetMkqlHeavyProgramMemoryLimit(
            newConfig.GetResourceManager().GetMkqlHeavyProgramMemoryLimit() + ++configDelta);
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *notification->Record.MutableConfig()->MutableTableServiceConfig() = newConfig;
        runtime.Send(new IEventHandle(service, edge, notification.Release()));
        UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(30)));
    };

    // Baseline: a fresh compile is cached, the follow-up request is a hit.
    const TString q1 = "SELECT 41 AS stale_generation;";
    send(q1);
    receive(false);
    send(q1);
    receive(true);

    // Hold the compile actor's response: the observer captures it (dropping it
    // from delivery) so the config change is processed deterministically while
    // the compilation is in flight, without relying on compilation speed.
    bool holdNext = false;
    TAutoPtr<IEventHandle> blockedCompile;
    const auto holdObserver = runtime.AddObserver<TEvKqp::TEvCompileResponse>(
        [&](TEvKqp::TEvCompileResponse::TPtr& ev) {
            if (holdNext && ev->Recipient == serviceActor) {
                holdNext = false;
                blockedCompile = ev.Release();
            }
        });
    auto holdCompile = [&] {
        holdNext = true;
        blockedCompile = nullptr;
        TDispatchOptions opts;
        // An observer drop never reaches FinalEvents (only PROCESSed events do),
        // so wait on a condition checked outside the event path.
        opts.CustomFinalCondition = [&] { return bool(blockedCompile); };
        runtime.DispatchEvents(opts, TDuration::Seconds(30));
        UNIT_ASSERT_C(blockedCompile, "Compile response should have been captured");
    };

    // The in-flight client still gets its (old-config) result ...
    const TString q2 = "SELECT 42 AS stale_generation;";
    send(q2);
    holdCompile();
    invalidateCache();
    runtime.Send(blockedCompile.Release());
    receive(false);

    // ... but the result must not have been inserted into the cleared cache.
    send(q2);
    receive(false);

    // Post-change compilations are cached as usual.
    send(q2);
    receive(true);

    // A recompile in flight across the config change reuses the cached uid;
    // its stale result must not be inserted under that uid either.
    const TString q3 = "SELECT 43 AS stale_generation;";
    send(q3);
    const TString q3Uid = receive(false)->Get()->CompileResult->Uid;
    recompile(q3Uid);
    holdCompile();
    invalidateCache();
    runtime.Send(blockedCompile.Release());
    receive(false);
    send(q3);
    receive(false);
    send(q3);
    receive(true);

    // The active cold PREPARE crosses a generation change before its UID is published.
    send("SELECT 44 AS stale_prepare;", true);
    holdCompile();
    invalidateCache();
    runtime.Send(blockedCompile.Release());
    const TString preparedUid = receive(false)->Get()->CompileResult->Uid;
    runtime.Send(IEventHandle::Create(service, edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(
        token, "", preparedUid, Nothing(), true, false, TInstant::Max(), nullptr, gucSettings,
        Nothing(), std::make_shared<std::atomic<bool>>(true), context)));
    auto execute = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
    UNIT_ASSERT(execute && execute->Get()->CompileResult);
    UNIT_ASSERT_VALUES_EQUAL(execute->Get()->CompileResult->Status, CompileCacheV2 ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::NOT_FOUND);

    if (CompileCacheV2) {
        const auto deadline = runtime.GetCurrentTime() + TDuration::Minutes(5);
        send("SELECT 45 AS expired_prepare;", true, deadline);
        holdCompile();
        invalidateCache();
        runtime.UpdateCurrentTime(deadline + TDuration::MicroSeconds(1));

        const auto counters = runtime.GetAppData().Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(counters);
        const auto started = counters->FindNamedCounter("name", "table.query.compilation.count");
        UNIT_ASSERT(started);
        const auto beforeRetry = started->Val();
        runtime.Send(blockedCompile.Release());
        auto expired = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(expired && expired->Get()->CompileResult);
        UNIT_ASSERT_VALUES_EQUAL(expired->Get()->CompileResult->Status, Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeRetry);
    }
}

auto GetYqlStreamIterator(
        TKikimrRunner& kikimr,
        ECollectQueryStatsMode mode,
        const TString& query) {
    NYdb::NScripting::TExecuteYqlRequestSettings settings;
    settings.CollectQueryStats(mode);

    NYdb::NScripting::TScriptingClient client(kikimr.GetDriver());

    auto it = client.StreamExecuteYqlScript(query, settings).GetValueSync();
    return it;
}

auto GetScanStreamIterator(
        TKikimrRunner& kikimr,
        ECollectQueryStatsMode mode,
        const TString& query) {
    auto db = kikimr.GetTableClient();

    TStreamExecScanQuerySettings settings;
    settings.CollectQueryStats(mode);

    auto it = db.StreamExecuteScanQuery(query, settings).GetValueSync();
    return it;
}

template <typename Iterator>
void MultiTxStatsFullExp(
        std::function<Iterator(TKikimrRunner&, ECollectQueryStatsMode, const TString&)> getIter) {
    auto kikimr = DefaultKikimrRunner();
    auto it = getIter(kikimr, ECollectQueryStatsMode::Profile, R"(
        SELECT * FROM `/Root/EightShard` WHERE Key BETWEEN 150 AND 266 ORDER BY Data LIMIT 4;
    )");
    auto res = CollectStreamResult(it);
    CompareYson(R"([
        [[1];[202u];["Value2"]];
        [[2];[201u];["Value1"]];
        [[3];[203u];["Value3"]]
    ])", res.ResultSetYson);

    UNIT_ASSERT(res.PlanJson);
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*res.PlanJson, &plan, true);
    auto node = FindPlanNodeByKv(plan, "Node Type", "TopSort-TableRangeScan");
    if (!node.IsDefined()) {
        node = FindPlanNodeByKv(plan, "Node Type", "TopSort-Filter-TableRangeScan");
    }
    UNIT_ASSERT_EQUAL(node.GetMap().at("Stats").GetMapSafe().at("Tasks").GetIntegerSafe(), 2);
}

Y_UNIT_TEST(MultiTxStatsFullExpYql) {
    MultiTxStatsFullExp<NYdb::NScripting::TYqlResultPartIterator>(GetYqlStreamIterator);
}

Y_UNIT_TEST(MultiTxStatsFullExpScan) {
    MultiTxStatsFullExp<NYdb::NTable::TScanQueryPartIterator>(GetScanStreamIterator);
}

template <typename Iterator>
void JoinNoStats(
        std::function<Iterator(TKikimrRunner&, ECollectQueryStatsMode, const TString&)> getIter) {
    auto kikimr = DefaultKikimrRunner();
    auto it = getIter(kikimr, ECollectQueryStatsMode::None, R"(
        SELECT count(*) FROM `/Root/EightShard` AS t JOIN `/Root/KeyValue` AS kv ON t.Data = kv.Key;
    )");
    auto res = CollectStreamResult(it);
    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(res.ResultSetYson, "[[16u]]");

    UNIT_ASSERT(!res.QueryStats);
    UNIT_ASSERT(!res.PlanJson);
}

Y_UNIT_TEST(JoinNoStatsYql) {
    JoinNoStats<NYdb::NScripting::TYqlResultPartIterator>(GetYqlStreamIterator);
}

Y_UNIT_TEST(JoinNoStatsScan) {
    JoinNoStats<NYdb::NTable::TScanQueryPartIterator>(GetScanStreamIterator);
}

template <typename Iterator>
TCollectedStreamResult JoinStatsBasic(
        std::function<Iterator(TKikimrRunner&, ECollectQueryStatsMode, const TString&)> getIter,
        bool StreamLookupJoin = false, const NKikimrConfig::TAppConfig& appConfig = {}) {
    TKikimrSettings settings(appConfig);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(StreamLookupJoin);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableKqpScanQuerySourceRead(true);
    TKikimrRunner kikimr(settings);

    auto it = getIter(kikimr, ECollectQueryStatsMode::Basic, R"(
        SELECT count(*) FROM `/Root/EightShard` AS t JOIN `/Root/KeyValue` AS kv ON t.Data = kv.Key;
    )");
    auto res = CollectStreamResult(it);
    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

    UNIT_ASSERT_VALUES_EQUAL(res.ResultSetYson, "[[16u]]");

    UNIT_ASSERT(res.QueryStats);
    return res;
}

Y_UNIT_TEST_TWIN(JoinStatsBasicYql, StreamLookupJoin) {
    auto res = JoinStatsBasic<NYdb::NScripting::TYqlResultPartIterator>(GetYqlStreamIterator, StreamLookupJoin);

    if (StreamLookupJoin) {
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access().size(), 2);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).name(), "/Root/EightShard");
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(1).table_access().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(1).table_access(0).name(), "/Root/KeyValue");
    }
}

Y_UNIT_TEST_TWIN(JoinStatsBasicScan, NewRbo) {
    auto res = JoinStatsBasic<NYdb::NTable::TScanQueryPartIterator>(GetScanStreamIterator,
        /*StreamLookupJoin=*/false, RowTablePlanConfig(NewRbo));

    UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases().size(), NewRbo ? 1 : 2);
    UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access().size(), 2);
    AssertTableStats(*res.QueryStats, "/Root/EightShard", {.ExpectedReads = 24});
    AssertTableStats(*res.QueryStats, "/Root/KeyValue", {.ExpectedReads = 2});
    if (res.QueryStats->query_phases(0).table_access(0).name() == "/Root/KeyValue") {
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).name(), "/Root/KeyValue");
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).partitions_count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(1).name(), "/Root/EightShard");
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(1).partitions_count(), 8);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).name(), "/Root/EightShard");
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).partitions_count(), 8);
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(1).name(), "/Root/KeyValue");
        UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(1).partitions_count(), 1);
    }

    UNIT_ASSERT(!res.PlanJson);
}

template <typename Iterator>
void MultiTxStatsFull(
        std::function<Iterator(TKikimrRunner&, ECollectQueryStatsMode, const TString&)> getResult,
        const TString& sortStage, NKikimrConfig::TAppConfig app = {}) {
    app.MutableTableServiceConfig()->SetEnableKqpScanQuerySourceRead(true);
    app.MutableTableServiceConfig()->SetEnableSimpleProgramsSinglePartitionOptimization(true);
    app.MutableTableServiceConfig()->SetExtractPredicateParameterListSizeLimit(10000);
    app.MutableTableServiceConfig()->SetEnableSimpleProgramsSinglePartitionOptimizationBroadPrograms(true);
    TKikimrRunner kikimr(app);
    auto it = getResult(kikimr, ECollectQueryStatsMode::Full, R"(
        SELECT * FROM `/Root/EightShard` WHERE Key BETWEEN 150 AND 266 ORDER BY Data LIMIT 4;
    )");
    auto res = CollectStreamResult(it);

    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(
        res.ResultSetYson,
        R"([[[1];[202u];["Value2"]];[[2];[201u];["Value1"]];[[3];[203u];["Value3"]]])"
    );

    UNIT_ASSERT(res.QueryStats);
    UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).name(), "/Root/EightShard");
    UNIT_ASSERT_VALUES_EQUAL(res.QueryStats->query_phases(0).table_access(0).partitions_count(), 2);

    UNIT_ASSERT(res.PlanJson);
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*res.PlanJson, &plan, true);
    Cerr << plan << Endl;
    auto node = FindPlanNodeByKv(plan, "Node Type", sortStage);
    UNIT_ASSERT_C(node.IsDefined(), *res.PlanJson);
    UNIT_ASSERT_EQUAL(node.GetMap().at("Stats").GetMapSafe().at("Tasks").GetIntegerSafe(), 1);
}

Y_UNIT_TEST(MultiTxStatsFullYql) {
    MultiTxStatsFull<NYdb::NScripting::TYqlResultPartIterator>(GetYqlStreamIterator, "TopSort");
}

Y_UNIT_TEST_TWIN(MultiTxStatsFullScan, NewRbo) {
    // The scan and its local TopSort share the same stage in new RBO.
    MultiTxStatsFull<NYdb::NTable::TScanQueryPartIterator>(GetScanStreamIterator,
        NewRbo ? "TopSort-TableRangeScan" : "TopSort", RowTablePlanConfig(NewRbo));
}

Y_UNIT_TEST(DeferredEffects) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();
    TString planJson;
    NJson::TJsonValue plan;

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        UPSERT INTO `/Root/TwoShard`
        SELECT Key + 100u AS Key, Value1 FROM `/Root/TwoShard` WHERE Key in (1,2,3,4,5);
    )", TTxControl::BeginTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    // TODO(sk): do proper phase dependency tracking
    //
    // NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
    // auto node = FindPlanNodeByKv(plan, "Node Type", "TablePointLookup");
    // UNIT_ASSERT_EQUAL(node.GetMap().at("Stats").GetMapSafe().at("Tasks").GetIntegerSafe(), 1);

    auto tx = result.GetTransaction();
    UNIT_ASSERT(tx);

    auto params = db.GetParamsBuilder()
        .AddParam("$key")
            .Uint32(100)
            .Build()
        .AddParam("$value")
            .String("New")
            .Build()
        .Build();

    result = session.ExecuteDataQuery(R"(

        DECLARE $key AS Uint32;
        DECLARE $value AS String;

        UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES
            ($key, $value);
    )", TTxControl::Tx(*tx).CommitTx(), std::move(params), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
    UNIT_ASSERT_VALUES_EQUAL(plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe().size(), 2);

    result = session.ExecuteDataQuery(R"(
        SELECT * FROM `/Root/TwoShard`;
        UPDATE `/Root/TwoShard` SET Value1 = "XXX" WHERE Key in (3,600);
    )", TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
    UNIT_ASSERT_VALUES_EQUAL(plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe().size(), 2);

    auto ru = result.GetResponseMetadata().find(NYdb::YDB_CONSUMED_UNITS_HEADER);
    UNIT_ASSERT(ru != result.GetResponseMetadata().end());

    UNIT_ASSERT(std::atoi(ru->second.c_str()) > 1);
}

Y_UNIT_TEST(DataQueryWithEffects) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        UPSERT INTO `/Root/TwoShard`
        SELECT Key + 1u AS Key, Value1 FROM `/Root/TwoShard`;
    )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    AssertSuccessResult(result);

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);

    auto node = FindPlanNodeByKv(plan, "Node Type", "Stage");
    UNIT_ASSERT_EQUAL(node.GetMap().at("Stats").GetMapSafe().at("Tasks").GetIntegerSafe(), 1);
}

Y_UNIT_TEST_TWIN(DataQueryMulti, NewRbo) {
    // Keep all four statements on the selected optimizer even when multi-statement fallback is enabled by default.
    auto app = RowTablePlanConfig(NewRbo);
    app.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
    TKikimrRunner kikimr(TKikimrSettings(app).SetWithSampleTables(false));
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        SELECT 1;
        SELECT 2;
        SELECT 3;
        SELECT 4;
    )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    AssertSuccessResult(result);

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
    // Legacy literal execution has no stages; NewRBO executes these expressions in stages.
    const auto& phases = plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe();
    UNIT_ASSERT_VALUES_EQUAL_C(phases.empty(), !NewRbo, result.GetQueryPlan());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 4);
    for (ui32 i = 0; i < 4; ++i) {
        CompareYson(FormatResultSetYson(result.GetResultSet(i)), TStringBuilder() << "[[" << i + 1 << "]]");
    }
}

Y_UNIT_TEST(TxIdInFullStatsPlan) {
    NKikimrConfig::TAppConfig app;
    app.MutableFeatureFlags()->SetEnableTxIdInStats(true);
    TKikimrRunner kikimr(app);
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        SELECT * FROM `/Root/TwoShard`;
    )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    AssertSuccessResult(result);

    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true), result.GetQueryPlan());

    // Executer TxId is reported per execution phase, so that the plan can be matched with
    // the TxId written by LWTrace probes.
    const auto& plans = plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe();
    UNIT_ASSERT_C(!plans.empty(), result.GetQueryPlan());

    bool txIdFound = false;
    for (const auto& phase : plans) {
        const auto* txId = phase.GetMapSafe().FindPtr("TxId");
        if (txId) {
            UNIT_ASSERT_C(txId->GetUIntegerSafe() > 0, result.GetQueryPlan());
            txIdFound = true;
        }
    }
    UNIT_ASSERT_C(txIdFound, result.GetQueryPlan());
}

Y_UNIT_TEST(NoTxIdWhenFeatureFlagDisabled) {
    // EnableTxIdInStats defaults to false: TxId must not appear in the plan.
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        SELECT * FROM `/Root/TwoShard`;
    )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    AssertSuccessResult(result);

    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true), result.GetQueryPlan());

    for (const auto& phase : plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe()) {
        UNIT_ASSERT_C(!phase.GetMapSafe().contains("TxId"), result.GetQueryPlan());
    }
}

Y_UNIT_TEST(NoTxIdForLiteralOnlyQuery) {
    NKikimrConfig::TAppConfig app;
    // Only the legacy literal executer guarantees execution without a transaction ID.
    app.MutableTableServiceConfig()->SetEnableNewRBO(false);
    app.MutableFeatureFlags()->SetEnableTxIdInStats(true);
    TKikimrRunner kikimr(app);
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    // Literal-only execution never reaches shards and gets no executer TxId,
    // so nothing must be reported (and nothing must crash).
    auto result = session.ExecuteDataQuery(R"(
        SELECT 1;
    )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);
    AssertSuccessResult(result);

    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true), result.GetQueryPlan());

    for (const auto& phase : plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans").GetArraySafe()) {
        UNIT_ASSERT_C(!phase.GetMapSafe().contains("TxId"), result.GetQueryPlan());
    }
}

Y_UNIT_TEST(RequestUnitForBadRequestExecute) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto result = session.ExecuteDataQuery(Q_(R"(
            INCORRECT_STMT
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), TExecDataQuerySettings().ReportCostInfo(true))
        .ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);

    auto ru = result.GetResponseMetadata().find(NYdb::YDB_CONSUMED_UNITS_HEADER);
    UNIT_ASSERT(ru != result.GetResponseMetadata().end());
    UNIT_ASSERT_VALUES_EQUAL(ru->second, "1");
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
    UNIT_ASSERT(result.GetConsumedRu() > 0);
}

Y_UNIT_TEST(RequestUnitForBadRequestExplicitPrepare) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto result = session.PrepareDataQuery(Q_(R"(
        INCORRECT_STMT
    )"), TPrepareDataQuerySettings().ReportCostInfo(true)).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);

    auto ru = result.GetResponseMetadata().find(NYdb::YDB_CONSUMED_UNITS_HEADER);
    UNIT_ASSERT(ru != result.GetResponseMetadata().end());
    UNIT_ASSERT_VALUES_EQUAL(ru->second, "1");
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::GENERIC_ERROR);
    UNIT_ASSERT(result.GetConsumedRu() > 0);
}

Y_UNIT_TEST(RequestUnitForSuccessExplicitPrepare) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto result = session.PrepareDataQuery(Q_(R"(
        SELECT 0; SELECT 1; SELECT 2; SELECT 3; SELECT 4;
        SELECT 5; SELECT 6; SELECT 7; SELECT 8; SELECT 9;
    )"), TPrepareDataQuerySettings().ReportCostInfo(true)).ExtractValueSync();
    result.GetIssues().PrintTo(Cerr);

    auto ru = result.GetResponseMetadata().find(NYdb::YDB_CONSUMED_UNITS_HEADER);
    UNIT_ASSERT(ru != result.GetResponseMetadata().end());
    UNIT_ASSERT(atoi(ru->second.c_str()) > 1);
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    UNIT_ASSERT(result.GetConsumedRu() > 1);
}

Y_UNIT_TEST(RequestUnitForExecute) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto query = Q1_(R"(
        SELECT COUNT(*) FROM TwoShard;
    )");

    auto settings = TExecDataQuerySettings()
        .KeepInQueryCache(true)
        .ReportCostInfo(true);

    // Cached/uncached executions
    for (ui32 i = 0; i < 2; ++i) {
        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        Cerr << "Consumed units: " << result.GetConsumedRu() << Endl;
        UNIT_ASSERT(result.GetConsumedRu() > 1);

        auto ru = result.GetResponseMetadata().find(NYdb::YDB_CONSUMED_UNITS_HEADER);
        UNIT_ASSERT(ru != result.GetResponseMetadata().end());
        UNIT_ASSERT(atoi(ru->second.c_str()) > 1);
    }
}

Y_UNIT_TEST(LegacySimplifiedPlanCpuWithActualRows) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Filter", "StageGuid": "stage-1",
            "Stats": {
                "Operator": [{"Type": "Filter", "Id": "0", "Rows": {"Sum": 6}}],
                "CpuTimeUs": {"Max": 7000}
            },
            "Operators": [{"Name": "Filter", "Id": "0", "Inputs": []}]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
    const auto filter = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "Filter");
    UNIT_ASSERT_VALUES_EQUAL_C(filter.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, simplifiedPlan);
    AssertCpuValues(filter, 7, 7, simplifiedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanStructuralCpu) {
    {
        const TString plan = R"({
            "Plan": {
                "Node Type": "Query",
                "Plans": [{
                    "Node Type": "Collect", "StageGuid": "collect-stage",
                    "Stats": {"CpuTimeUs": {"Max": 7000}},
                    "Plans": [{
                        "Node Type": "TableFullScan", "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                    }]
                }]
            }
        })";

        const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
        const auto fullScan = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "TableFullScan");
        AssertCpuValues(fullScan, 7, 7, simplifiedPlan);
    }

    {
        const TString plan = R"({
            "Plan": {
                "Node Type": "Query",
                "Plans": [{
                    "Node Type": "Collect", "StageGuid": "collect-stage",
                    "Stats": {"CpuTimeUs": {"Max": 7000}},
                    "Plans": [
                        {
                            "Node Type": "LeftScan", "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                        },
                        {
                            "Node Type": "RightScan", "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                        }
                    ]
                }]
            }
        })";

        const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
        AssertNoCpuValues(simplifiedPlan, simplifiedPlan);
    }

    {
        const TString plan = R"({
            "Plan": {
                "Node Type": "Query",
                "Plans": [{
                    "Node Type": "Collect", "StageGuid": "collect-stage",
                    "Stats": {"CpuTimeUs": {"Max": 7000}},
                    "Plans": [{
                        "Node Type": "TableFullScan", "StageGuid": "scan-stage",
                        "Stats": {"CpuTimeUs": {"Max": 3000}},
                        "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                    }]
                }]
            }
        })";

        const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
        const auto fullScan = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "TableFullScan");
        AssertCpuValues(fullScan, 3, 3, simplifiedPlan);
    }
}

Y_UNIT_TEST(LegacySimplifiedPlanSyntheticLookupCpu) {
    {
        const TString plan = R"({
            "Plan": {
                "Node Type": "Collect", "StageGuid": "lookup-stage",
                "Stats": {"CpuTimeUs": {"Max": 7000}},
                "Plans": [{
                    "Node Type": "TableLookup", "Table": "/Root/t1",
                    "Columns": ["Value"], "LookupKeyColumns": ["Key"],
                    "Plans": []
                }]
            }
        })";

        const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
        const auto lookup = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "TableLookup");
        AssertCpuValues(lookup, 7, 7, simplifiedPlan);
    }

    {
        const TString plan = R"({
            "Plan": {
                "Node Type": "Collect", "StageGuid": "lookup-join-stage",
                "Stats": {"CpuTimeUs": {"Max": 7000}},
                "Plans": [{
                    "Node Type": "TableLookupJoin", "Table": "/Root/t1",
                    "Columns": ["Value"], "LookupKeyColumns": ["Key"]
                }]
            }
        })";

        const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
        const auto lookup = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "Lookup");
        AssertCpuValues(lookup, 7, 7, simplifiedPlan);
    }
}

Y_UNIT_TEST(LegacySimplifiedPlanCpuBoundariesAndCumulativeValue) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Query",
            "Plans": [
                {
                    "Node Type": "Filter", "PlanNodeId": 1, "StageGuid": "filter-stage",
                    "Stats": {"CpuTimeUs": {"Max": 7000}},
                    "Operators": [{"Name": "Filter", "Inputs": [{"ExternalPlanNodeId": 2}]}],
                    "Plans": [{
                        "Node Type": "TableFullScan", "PlanNodeId": 2, "StageGuid": "scan-stage",
                        "Stats": {"CpuTimeUs": {"Max": 3000}},
                        "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                    }]
                },
                {
                    "Node Type": "Precompute", "Subplan Name": "precompute_1",
                    "Plans": [{
                        "Node Type": "TableRangeScan",
                        "Operators": [{"Name": "TableRangeScan", "Inputs": []}]
                    }]
                },
                {
                    "Node Type": "Collect", "StageGuid": "cte-owner-stage",
                    "Stats": {"CpuTimeUs": {"Max": 11000}},
                    "Plans": [{"Node Type": "CTE", "CTE Name": "precompute_1"}]
                }
            ]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);

    const auto filterNode = FindRequiredPlanNodeByKv(simplifiedPlan, "Node Type", "Filter");

    const auto filter = FindRequiredPlanNodeByKv(filterNode, "Name", "Filter");
    AssertCpuValues(filter, 7, 10, simplifiedPlan);

    const auto scan = FindRequiredPlanNodeByKv(filterNode, "Name", "TableFullScan");
    AssertCpuValues(scan, 3, 3, simplifiedPlan);

    const auto precomputeScan = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "TableRangeScan");
    AssertNoCpuValues(precomputeScan, simplifiedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanInheritedCpuStopsAtExternalEdge) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Query",
            "Plans": [{
                "Node Type": "Collect", "StageGuid": "collect-stage",
                "Stats": {"CpuTimeUs": {"Max": 7000}},
                "Plans": [{
                    "Node Type": "Filter", "PlanNodeId": 1,
                    "Operators": [{"Name": "Filter", "Inputs": [{"ExternalPlanNodeId": 2}]}],
                    "Plans": [{
                        "Node Type": "TableFullScan", "PlanNodeId": 2,
                        "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                    }]
                }]
            }]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);

    const auto filterNode = FindRequiredPlanNodeByKv(simplifiedPlan, "Node Type", "Filter");

    const auto filter = FindRequiredPlanNodeByKv(filterNode, "Name", "Filter");
    AssertCpuValues(filter, 7, 7, simplifiedPlan);

    const auto scan = FindRequiredPlanNodeByKv(filterNode, "Name", "TableFullScan");
    AssertNoCpuValues(scan, simplifiedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanDuplicateIndexesUseLastValue) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Query",
            "Plans": [
                {
                    "Node Type": "FilterStage",
                    "Operators": [{"Name": "Filter", "Inputs": [{"ExternalPlanNodeId": 7}]}]
                },
                {
                    "Node Type": "FirstDuplicate", "PlanNodeId": 7,
                    "Operators": [{"Name": "FirstDuplicate", "Inputs": []}]
                },
                {
                    "Node Type": "LastDuplicate", "PlanNodeId": 7,
                    "Operators": [{"Name": "LastDuplicate", "Inputs": []}]
                },
                {
                    "Node Type": "Precompute", "Subplan Name": "precompute_duplicate",
                    "Plans": [{
                        "Node Type": "FirstValue", "Operators": [{"Name": "FirstValue", "Inputs": []}]
                    }]
                },
                {
                    "Node Type": "Precompute", "Subplan Name": "precompute_duplicate",
                    "Plans": [{
                        "Node Type": "LastValue", "Operators": [{"Name": "LastValue", "Inputs": []}]
                    }]
                },
                {
                    "Node Type": "CteOwner",
                    "Plans": [{"Node Type": "CTE", "CTE Name": "precompute_duplicate"}]
                }
            ]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
    const auto filter = FindRequiredPlanNodeByKv(simplifiedPlan, "Node Type", "Filter");
    UNIT_ASSERT_C(FindPlanNodeByKv(filter, "Name", "LastDuplicate").IsDefined(), simplifiedPlan);
    UNIT_ASSERT_C(!FindPlanNodeByKv(filter, "Name", "FirstDuplicate").IsDefined(), simplifiedPlan);

    const auto cteOwner = FindRequiredPlanNodeByKv(simplifiedPlan, "Node Type", "CteOwner");
    UNIT_ASSERT_C(FindPlanNodeByKv(cteOwner, "Name", "LastValue").IsDefined(), simplifiedPlan);
    UNIT_ASSERT_C(!FindPlanNodeByKv(cteOwner, "Name", "FirstValue").IsDefined(), simplifiedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanMultiOperatorCpuOwner) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Stage",
            "Stats": {"CpuTimeUs": {"Max": 7000}},
            "Operators": [
                {"Name": "Filter", "Inputs": [{"InternalOperatorId": 1}]},
                {"Name": "Aggregate", "Inputs": []}
            ]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
    const auto filter = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "Filter");
    AssertCpuValues(filter, 7, 7, simplifiedPlan);

    const auto aggregate = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "Aggregate");
    AssertNoCpuValues(aggregate, simplifiedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanCpuAbsentAndScriptPlan) {
    const TString plan = R"({
        "Plan": {
            "Node Type": "Query",
            "Plans": [{
                "Node Type": "Collect",
                "Plans": [{
                    "Node Type": "ScanStage",
                    "Stats": {"OutputRows": {"Sum": 6}, "OutputBytes": {"Sum": 48}, "Tasks": 2},
                    "Operators": [{"Name": "TableFullScan", "Inputs": []}]
                }]
            }]
        }
    })";

    const auto simplifiedPlan = GetLegacySimplifiedPlan(plan);
    AssertNoCpuValues(simplifiedPlan, simplifiedPlan);

    const auto scan = FindRequiredPlanNodeByKv(simplifiedPlan, "Name", "TableFullScan");
    UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-Rows").GetIntegerSafe(), 6, simplifiedPlan);
    UNIT_ASSERT_VALUES_EQUAL_C(scan.GetMapSafe().at("A-Size").GetDoubleSafe(), 48, simplifiedPlan);

    const TVector<const TString> queryPlans = {plan};
    const auto serializedScriptPlan = SerializeScriptPlan(queryPlans);
    NJson::TJsonValue scriptPlan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(serializedScriptPlan, &scriptPlan, true), serializedScriptPlan);
    AssertNoCpuValues(scriptPlan, scriptPlan);

    const auto& scriptQuery = scriptPlan.GetMapSafe().at("queries").GetArraySafe().front();
    const auto& scriptSimplifiedPlan = scriptQuery.GetMapSafe().at("SimplifiedPlan");
    const auto scriptScan = FindRequiredPlanNodeByKv(scriptSimplifiedPlan, "Name", "TableFullScan");
    UNIT_ASSERT_VALUES_EQUAL_C(scriptScan.GetMapSafe().at("A-Rows").GetIntegerSafe(), 6, scriptPlan);
    UNIT_ASSERT_VALUES_EQUAL_C(scriptScan.GetMapSafe().at("A-Size").GetDoubleSafe(), 48, scriptPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanTableFullScanActualStats) {
    NKikimrConfig::TAppConfig app;
    app.MutableTableServiceConfig()->SetEnableNewRBO(false);

    TKikimrRunner kikimr{TKikimrSettings(app)};
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    const auto execute = [&](const TString& query) {
        auto result = session.ExecuteDataQuery(
            query,
            TTxControl::BeginTx().CommitTx(),
            settings
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        UNIT_ASSERT_C(NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true), result.GetQueryPlan());
        return plan.GetMapSafe().at("SimplifiedPlan");
    };

    const auto fullScanPlan = execute(R"(
        SELECT Key, Value1 FROM `/Root/TwoShard`;
    )");
    const auto fullScan = FindPlanNodeByKv(fullScanPlan, "Name", "TableFullScan");
    UNIT_ASSERT_C(fullScan.IsDefined(), fullScanPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().contains("A-Rows"), fullScanPlan);
    UNIT_ASSERT_VALUES_EQUAL_C(fullScan.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, fullScanPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().contains("A-Size"), fullScanPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().at("A-Size").GetDoubleSafe() > 0, fullScanPlan);
    const auto cpuValues = FindPlanNodes(fullScanPlan, "A-Cpu");
    UNIT_ASSERT_C(!cpuValues.empty(), fullScanPlan);
    for (const auto& cpu : cpuValues) {
        UNIT_ASSERT_C(cpu.GetDoubleSafe() >= 0, fullScanPlan);
    }

    const auto limitedPlan = execute(R"(
        SELECT Key, Value1 FROM `/Root/TwoShard` LIMIT 3;
    )");
    const auto limitNode = FindPlanNodeByKv(limitedPlan, "Node Type", "Limit");
    UNIT_ASSERT_C(limitNode.IsDefined(), limitedPlan);

    const auto limit = FindPlanNodeByKv(limitNode, "Name", "Limit");
    UNIT_ASSERT_C(limit.IsDefined(), limitedPlan);
    UNIT_ASSERT_C(limit.GetMapSafe().contains("A-Rows"), limitedPlan);
    UNIT_ASSERT_VALUES_EQUAL_C(limit.GetMapSafe().at("A-Rows").GetDoubleSafe(), 3, limitedPlan);

    const auto limitedScan = FindPlanNodeByKv(limitNode, "Name", "TableFullScan");
    UNIT_ASSERT_C(limitedScan.IsDefined(), limitedPlan);
    UNIT_ASSERT_C(limitedScan.GetMapSafe().contains("A-Rows"), limitedPlan);
    UNIT_ASSERT_C(limitedScan.GetMapSafe().at("A-Rows").GetDoubleSafe() > 0, limitedPlan);
    UNIT_ASSERT_C(limitedScan.GetMapSafe().contains("A-Size"), limitedPlan);
    UNIT_ASSERT_C(limitedScan.GetMapSafe().at("A-Size").GetDoubleSafe() > 0, limitedPlan);
}

Y_UNIT_TEST(LegacySimplifiedPlanQueryServiceTableFullScanActualStats) {
    NKikimrConfig::TAppConfig app;
    app.MutableTableServiceConfig()->SetEnableNewRBO(false);

    TKikimrRunner kikimr{TKikimrSettings(app)};
    auto client = kikimr.GetQueryClient();
    auto settings = NYdb::NQuery::TExecuteQuerySettings()
        .StatsMode(NYdb::NQuery::EStatsMode::Full);

    auto result = client.ExecuteQuery(R"(
        SELECT Key, Value1 FROM `/Root/TwoShard`;
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT(result.GetStats());
    UNIT_ASSERT(result.GetStats()->GetPlan());

    NJson::TJsonValue plan;
    UNIT_ASSERT_C(
        NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true),
        *result.GetStats()->GetPlan());
    const auto simplifiedPlan = plan.GetMapSafe().at("SimplifiedPlan");

    const auto fullScan = FindPlanNodeByKv(simplifiedPlan, "Name", "TableFullScan");
    UNIT_ASSERT_C(fullScan.IsDefined(), simplifiedPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().contains("A-Rows"), simplifiedPlan);
    UNIT_ASSERT_VALUES_EQUAL_C(fullScan.GetMapSafe().at("A-Rows").GetDoubleSafe(), 6, simplifiedPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().contains("A-Size"), simplifiedPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().at("A-Size").GetDoubleSafe() > 0, simplifiedPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().contains("A-Cpu"), simplifiedPlan);
    UNIT_ASSERT_C(fullScan.GetMapSafe().at("A-Cpu").GetDoubleSafe() >= 0, simplifiedPlan);
}

// Per-stage per-node task distribution: Stats.Nodes = [{NodeId, Tasks, Finished}] in FULL mode.
// Literal phases carry no node info, so only stages that have Nodes are checked against their totals.
Y_UNIT_TEST(StageNodesFull) {
    TKikimrRunner kikimr(TKikimrSettings().SetNodeCount(2));
    auto client = kikimr.GetQueryClient();
    auto settings = NYdb::NQuery::TExecuteQuerySettings()
        .StatsMode(NYdb::NQuery::EStatsMode::Full);

    auto result = client.ExecuteQuery(R"(
        SELECT COUNT(*) FROM `/Root/EightShard`;
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT(result.GetStats());
    UNIT_ASSERT(result.GetStats()->GetPlan());

    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true), *result.GetStats()->GetPlan());

    auto* runtime = kikimr.GetTestServer().GetRuntime();
    std::set<ui64> clusterNodeIds;
    for (ui32 i = 0; i < runtime->GetNodeCount(); ++i) {
        clusterNodeIds.insert(runtime->GetNodeId(i));
    }

    ui32 stagesWithNodes = 0;
    std::function<void(const NJson::TJsonValue&)> checkStages = [&](const NJson::TJsonValue& node) {
        if (node.IsMap()) {
            if (auto* stats = node.GetMapSafe().FindPtr("Stats"); stats && stats->IsMap() && stats->Has("Nodes")) {
                ++stagesWithNodes;
                UNIT_ASSERT_C(stats->GetValueByPath("MemoryUsageMB.History"), plan);
                UNIT_ASSERT_C(stats->GetValueByPath("MaxMemoryUsage.Sum"), plan);
                UNIT_ASSERT_C(!stats->GetValueByPath("MaxMemoryUsage.History"), plan);
                ui64 tasks = 0;
                ui64 finished = 0;
                ui64 lastNodeId = 0;
                for (const auto& nodeStats : stats->GetMapSafe().at("Nodes").GetArraySafe()) {
                    auto nodeId = nodeStats.GetMapSafe().at("NodeId").GetUIntegerSafe();
                    auto nodeTasks = nodeStats.GetMapSafe().at("Tasks").GetUIntegerSafe();
                    auto nodeFinished = nodeStats.GetMapSafe().at("Finished").GetUIntegerSafe();
                    UNIT_ASSERT_C(clusterNodeIds.contains(nodeId), plan);
                    UNIT_ASSERT_C(nodeId > lastNodeId, plan);
                    UNIT_ASSERT_C(nodeTasks > 0, plan);
                    UNIT_ASSERT_C(nodeFinished <= nodeTasks, plan);
                    lastNodeId = nodeId;
                    tasks += nodeTasks;
                    finished += nodeFinished;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(tasks, stats->GetMapSafe().at("Tasks").GetUIntegerSafe(), plan);
                UNIT_ASSERT_VALUES_EQUAL_C(finished, stats->GetMapSafe().at("FinishedTasks").GetUIntegerSafe(), plan);
            }
            for (const auto& [_, child] : node.GetMapSafe()) {
                checkStages(child);
            }
        } else if (node.IsArray()) {
            for (const auto& child : node.GetArraySafe()) {
                checkStages(child);
            }
        }
    };
    checkStages(plan);
    UNIT_ASSERT_C(stagesWithNodes > 0, plan);
}

Y_UNIT_TEST(StatsProfile) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Profile);

    auto result = session.ExecuteDataQuery(R"(
        SELECT COUNT(*) FROM TwoShard;
    )", TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    Cerr << result.GetQueryPlan() << Endl;

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);

    auto node1 = FindPlanNodeByKv(plan, "Node Type", "ResultSet");
    const auto& nodes = node1.GetMap().at("Nodes").GetArraySafe();
    UNIT_ASSERT_GE(nodes.size(), 1);
    for (const auto& node : nodes) {
        UNIT_ASSERT_C(node.GetValueByPath("MemoryUsageMB.History"), plan);
        UNIT_ASSERT_C(node.GetValueByPath("MaxMemoryUsage.Sum"), plan);
        UNIT_ASSERT_C(!node.GetValueByPath("MaxMemoryUsage.History"), plan);
    }
}

void CheckQueryMemoryHistory(const NJson::TJsonValue& plan, bool channelTracking) {
    bool hasTaskMemory = false;
    bool hasChannelMemory = false;
    for (const auto& phase : plan["Plan"]["Plans"].GetArraySafe()) {
        const auto* memory = phase.GetValueByPath("QueryMemoryUsageMB");
        if (!memory) {
            continue;
        }
        const auto& times = (*memory)["TimeMs"].GetArraySafe();
        UNIT_ASSERT(!times.empty());
        for (const auto* name : {"TaskMemoryMB", "ExtraMemoryMB", "ChannelMemoryMB", "ArrowMemoryMB"}) {
            UNIT_ASSERT_VALUES_EQUAL((*memory)[name].GetArraySafe().size(), times.size());
        }
        for (const auto& mb : (*memory)["TaskMemoryMB"].GetArraySafe()) {
            hasTaskMemory |= mb.GetUIntegerSafe() > 0;
        }
        for (const auto& mb : (*memory)["ChannelMemoryMB"].GetArraySafe()) {
            hasChannelMemory |= mb.GetUIntegerSafe() > 0;
        }
    }
    UNIT_ASSERT_C(hasTaskMemory, plan);
    UNIT_ASSERT_VALUES_EQUAL_C(hasChannelMemory, channelTracking, plan);
}

Y_UNIT_TEST_TWIN(QueryMemoryFullWithoutChannelTracking, EnableComputeSchedulerMemory) {
    NKikimrConfig::TAppConfig app;
    app.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);
    app.MutableTableServiceConfig()->SetEnableChannelMemoryTracking(false);
    TKikimrRunner kikimr{TKikimrSettings(app)};

    const TString query = "SELECT COUNT(*) FROM `/Root/EightShard`;";
    auto it = GetScanStreamIterator(kikimr, ECollectQueryStatsMode::Full, query);
    const auto res = CollectStreamResult(it);
    UNIT_ASSERT(res.PlanJson);
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*res.PlanJson, &plan, true);
    CheckQueryMemoryHistory(plan, false);
    UNIT_ASSERT(!res.PlanJson->Contains("GlobalMemoryUsageMB"));

    auto basic = GetScanStreamIterator(kikimr, ECollectQueryStatsMode::Basic, query);
    UNIT_ASSERT(!CollectStreamResult(basic).PlanJson);
}

// The per node memory history of a profiled query carries what the query holds on the node (Memory + ExternalMemory
// via the compute scheduler or, without FeatureFlags.EnableComputeSchedulerMemory, the resource manager), reported by
// the query quota manager of the node service: at least the start prepay of the tasks and the channels. A scan query
// never runs its tasks locally in the executer, they go to the node service
Y_UNIT_TEST_TWIN(NodeMemQueryAllocatedProfile, EnableComputeSchedulerMemory) {
    NKikimrConfig::TAppConfig app;
    app.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);
    app.MutableTableServiceConfig()->SetEnableChannelMemoryTracking(true);
    TKikimrRunner kikimr{TKikimrSettings(app)};

    auto it = GetScanStreamIterator(kikimr, ECollectQueryStatsMode::Profile, R"(
        SELECT COUNT(*) FROM `/Root/EightShard`;
    )");
    auto res = CollectStreamResult(it);
    UNIT_ASSERT(res.PlanJson);

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*res.PlanJson, &plan, true);
    CheckQueryMemoryHistory(plan, true);

    ui32 histories = 0;
    std::function<void(const NJson::TJsonValue&)> check = [&](const NJson::TJsonValue& value) {
        if (value.IsMap()) {
            for (const auto& [key, child] : value.GetMapSafe()) {
                if (key == "GlobalMemoryUsageMB") {
                    const auto& times = child.GetMapSafe().at("TimeMs").GetArraySafe();
                    const auto& allocated = child.GetMapSafe().at("MemQueryAllocated").GetArraySafe();
                    UNIT_ASSERT_VALUES_EQUAL(allocated.size(), times.size());
                    ui64 maxAllocated = 0;
                    for (const auto& mb : allocated) {
                        maxAllocated = std::max<ui64>(maxAllocated, mb.GetUIntegerSafe());
                    }
                    UNIT_ASSERT_GE_C(maxAllocated, 1, *res.PlanJson);
                    ++histories;
                } else {
                    check(child);
                }
            }
        } else if (value.IsArray()) {
            for (const auto& child : value.GetArraySafe()) {
                check(child);
            }
        }
    };
    check(plan);
    UNIT_ASSERT_GT_C(histories, 0, *res.PlanJson);
}

void CheckStreamLookupStats(bool streamLookupJoin, bool newRbo) {
    TKikimrRunner kikimr(StreamLookupSettings(streamLookupJoin, newRbo));
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    CreateStreamLookupTables(session);

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        $keys = SELECT Key FROM `/Root/KeyValue`;
        SELECT * FROM `/Root/TwoShard` WHERE Key in $keys;
    )", TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    CompareYsonUnordered(R"([[[1u];["One"];[-1]];[[2u];["Two"];[0]]])", FormatResultSetYson(result.GetResultSet(0)));

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
    // The simplified plan keeps the lookup separate from the implicit result limit.
    FindRequiredPlanNodeByKv(plan.GetMapSafe().at("SimplifiedPlan"), "Node Type", "TableLookup");

    auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());

    if (streamLookupJoin) {
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).affected_shards(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).partitions_count(), 1);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).name(), "/Root/KeyValue");
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).reads().rows(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).affected_shards(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).table_access().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).table_access(0).name(), "/Root/TwoShard");
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).table_access(0).partitions_count(), 1);
    }

    AssertTableStats(result, "/Root/TwoShard", {
        .ExpectedReads = 2,
    });
}

Y_UNIT_TEST_TWIN(StreamLookupStats, StreamLookupJoin) {
    CheckStreamLookupStats(StreamLookupJoin, /*newRbo=*/false);
}

Y_UNIT_TEST_TWIN(StreamLookupStatsNewRbo, StreamLookupJoin) {
    CheckStreamLookupStats(StreamLookupJoin, /*newRbo=*/true);
}

Y_UNIT_TEST(SelfJoin) {
    NKikimrConfig::TAppConfig app;
    app.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(true);

    TKikimrRunner kikimr{ TKikimrSettings(app) };
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TExecDataQuerySettings settings;
    settings.CollectQueryStats(ECollectQueryStatsMode::Full);

    auto result = session.ExecuteDataQuery(R"(
        SELECT a.Key FROM `/Root/TwoShard` AS a INNER JOIN `/Root/TwoShard` AS b ON a.Key = b.Key;
    )", TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    Cerr << result.GetQueryPlan() << Endl;

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);

    auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());

    UNIT_ASSERT_VALUES_EQUAL(stats.query_phases().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).affected_shards(), 2);
    UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).partitions_count(), 4); // TODO: fix it

    AssertTableStats(result, "/Root/TwoShard", {
        .ExpectedReads = 12,
    });
}

Y_UNIT_TEST(SysViewClientLost) {
    TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false));

    auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); } );
    auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); } );

    kikimr.RunCall( [&] {
        CreateLargeTable(kikimr, 500000, 10, 100, 5000, 1);
        return true;
    });

    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    ui32 updateCount = 0;
    auto grab = [&updateCount](TAutoPtr<IEventHandle>& ev) -> auto {
        if (ev->GetTypeRewrite() == NSysView::TEvSysView::TEvCollectQueryStats::EventType) {
            ++updateCount;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    };

    runtime.SetObserverFunc(grab);

    TStringStream timeoutedRequestStream;
    timeoutedRequestStream << R"(
        SELECT COUNT(*) FROM `/Root/LargeTable` WHERE SUBSTRING(DataText, 50, 5) = "22222";
    )";
    TString timeoutedRequest = timeoutedRequestStream.Str();

    auto settings = TStreamExecScanQuerySettings();
    settings.ClientTimeout(TDuration::MilliSeconds(50));
    auto resultFuture = kikimr.RunInThreadPool([&]{
        return db.StreamExecuteScanQuery(timeoutedRequest).GetValueSync();});

    TDispatchOptions opts;
    opts.FinalEvents.emplace_back([&updateCount](IEventHandle&) {
        return updateCount > 0;
    });
    runtime.DispatchEvents(opts);

    auto result = runtime.WaitFuture(resultFuture);
    UNIT_ASSERT_VALUES_EQUAL_C(updateCount, 1, "updated views more than once: " << updateCount);
}

Y_UNIT_TEST(SysViewCancelled) {
    TKikimrRunner kikimr;
    CreateLargeTable(kikimr, 500000, 10, 100, 5000, 1);

    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    {
        TStringStream request;
        request << "SELECT * FROM `/Root/.sys/top_queries_by_read_bytes_one_hour` ORDER BY Duration";

        auto it = db.StreamExecuteScanQuery(request.Str()).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        ui64 rowsCount = 0;
        for (;;) {
            auto streamPart = it.ReadNext().GetValueSync();
            if (!streamPart.IsSuccess()) {
                UNIT_ASSERT_C(streamPart.EOS(), streamPart.GetIssues().ToString());
                break;
            }

            if (streamPart.HasResultSet()) {
                auto resultSet = streamPart.ExtractResultSet();

                NYdb::TResultSetParser parser(resultSet);
                while (parser.TryNextRow()) {
                    auto value = parser.ColumnParser("QueryText").GetOptionalUtf8();
                    UNIT_ASSERT(value);
                    rowsCount++;
                }
            }
        }
        UNIT_ASSERT(rowsCount == 1);
    }

    TStringStream cancelledRequest;
    cancelledRequest << "SELECT COUNT(*) FROM `/Root/LargeTable` WHERE SUBSTRING(DataText, 50, 5) = \"33333\"";
    auto prepareResult = session.PrepareDataQuery(cancelledRequest.Str()).GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(prepareResult.GetStatus(), NYdb::EStatus::SUCCESS, prepareResult.GetIssues().ToString());
    auto dataQuery = prepareResult.GetQuery();

    auto settings = TExecDataQuerySettings();
    settings.CancelAfter(TDuration::MilliSeconds(100));

    auto result = dataQuery.Execute(TTxControl::BeginTx().CommitTx(), settings).GetValueSync();

    result.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(),  NYdb::EStatus::CANCELLED);

    {
        TStringStream request;
        request << "SELECT * FROM `/Root/.sys/top_queries_by_read_bytes_one_hour` ORDER BY Duration";

        auto it = db.StreamExecuteScanQuery(request.Str()).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        ui64 queryCount = 0;
        ui64 rowsCount = 0;
        for (;;) {
            auto streamPart = it.ReadNext().GetValueSync();
            if (!streamPart.IsSuccess()) {
                UNIT_ASSERT_C(streamPart.EOS(), streamPart.GetIssues().ToString());
                break;
            }

            if (streamPart.HasResultSet()) {
                auto resultSet = streamPart.ExtractResultSet();

                NYdb::TResultSetParser parser(resultSet);
                while (parser.TryNextRow()) {
                    auto value = parser.ColumnParser("QueryText").GetOptionalUtf8();
                    UNIT_ASSERT(value);
                    if (*value == cancelledRequest.Str()) {
                        queryCount++;
                    }
                    rowsCount++;
                }
            }
        }

        UNIT_ASSERT(queryCount == 1);
        UNIT_ASSERT(rowsCount == 3);
    }
}

Y_UNIT_TEST(OneShardLocalExec) {
    auto kikimr = DefaultKikimrRunner();
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

    UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), 1);
    {
        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), 2);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (1, "1");
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), 3);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), 4);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES (1, "1");
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), 5);
    }
    UNIT_ASSERT_VALUES_EQUAL(counters.NonLocalSingleNodeReqCount->Val(), 0);
}

Y_UNIT_TEST(OneShardNonLocalExec) {
    TKikimrRunner kikimr(TKikimrSettings().SetNodeCount(2));
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto firstNodeId = kikimr.GetTestServer().GetRuntime()->GetFirstNodeId();
    Cerr << "OneShardNonLocalExec: firstNodeId=" << firstNodeId
         << " nodeCount=" << kikimr.GetTestServer().GetRuntime()->GetNodeCount() << Endl;

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

    auto expectedTotalSingleNodeReqCount = counters.TotalSingleNodeReqCount->Val();
    auto expectedNonLocalSingleNodeReqCount = counters.NonLocalSingleNodeReqCount->Val();

    auto drainNode = [runtime = kikimr.GetTestServer().GetRuntime()](size_t nodeId, bool undrain = false) {
        Cerr << "drainNode: nodeId=" << nodeId << " undrain=" << undrain << Endl;
        auto sender = runtime->AllocateEdgeActor();
        IEventBase* ev = nullptr;
        if (undrain) {
            ev = new TEvHive::TEvSetDown(nodeId, false);
        } else {
            ev = new TEvHive::TEvDrainNode(nodeId);
        }
        runtime->SendToPipe(72057594037968897, sender, ev, 0, GetPipeConfigWithRetries());
        if (undrain) {
            TAutoPtr<IEventHandle> handle;
            runtime->GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle, TDuration::Seconds(30));
            Cerr << "drainNode: undrain completed" << Endl;
        } else {
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime->GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            Cerr << "drainNode: completed, status=" << (drainResponse ? static_cast<int>(drainResponse->Record.GetStatus()) : -1)
                 << " movements=" << (drainResponse ? drainResponse->Record.GetMovements() : -1) << Endl;
        }
    };

    auto waitTablets = [&session](size_t nodeId) mutable {
        Cerr << "waitTablets: waiting for all tablets on nodeId=" << nodeId << Endl;
        TDescribeTableSettings describeTableSettings =
            TDescribeTableSettings()
                .WithTableStatistics(true)
                .WithPartitionStatistics(true)
                .WithShardNodesInfo(true);

        bool done = false;
        for (int i = 0; i < 5; i++) {
            std::unordered_set<ui32> nodeIds;
            auto res = session.DescribeTable("/Root/EightShard", describeTableSettings)
                .ExtractValueSync();

            UNIT_ASSERT_EQUAL(res.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res.GetTableDescription().GetPartitionsCount(), 8);
            UNIT_ASSERT_VALUES_EQUAL(res.GetTableDescription().GetPartitionStats().size(), 8);
            for (const auto& s : res.GetTableDescription().GetPartitionStats()) {
                nodeIds.emplace(s.LeaderNodeId);
            }
            Cerr << "waitTablets: attempt " << i << ", tablet leader nodes: {";
            for (auto it = nodeIds.begin(); it != nodeIds.end(); ++it) {
                if (it != nodeIds.begin()) Cerr << ", ";
                Cerr << *it;
            }
            Cerr << "}, expecting nodeId=" << nodeId << Endl;
            if (nodeIds.size() == 1 && *nodeIds.begin() == nodeId) {
                done = true;
                break;
            }
            Sleep(TDuration::Seconds(5));
        }
        UNIT_ASSERT_C(done, "unable to wait tablets move on specific node");
    };

    // Move all tablets on the node2, we have a grpc connection to node 1
    // so all sessions will be created on the node 1
    drainNode(firstNodeId);
    waitTablets(firstNodeId + 1);

    {
        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/EightShard` (Key, Data) VALUES (1, 1);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPSERT INTO `/Root/EightShard` (Key, Data) VALUES (1, 1);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }

    expectedNonLocalSingleNodeReqCount += 6;
    UNIT_ASSERT_VALUES_EQUAL(counters.NonLocalSingleNodeReqCount->Val(), expectedNonLocalSingleNodeReqCount);

    // Now resume node 1 and move all tablets on the node1
    // so all tablets will be on the same node with session
    drainNode(firstNodeId, true);
    drainNode(firstNodeId + 1);
    waitTablets(firstNodeId);

    {
        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/EightShard` (Key, Data) VALUES (1, 1);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPSERT INTO `/Root/EightShard` (Key, Data) VALUES (1, 1);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = session.ExecuteDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    {
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            UPDATE `/Root/EightShard` SET Data = 111 WHERE Key = 1;
            SELECT * FROM `/Root/EightShard` WHERE Key = 1;
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(counters.TotalSingleNodeReqCount->Val(), ++expectedTotalSingleNodeReqCount);
    }
    // All executions are local - same value of counter
    UNIT_ASSERT_VALUES_EQUAL(counters.NonLocalSingleNodeReqCount->Val(), expectedNonLocalSingleNodeReqCount);
}

Y_UNIT_TEST_TWIN(CreateTableAsStats, IsOlap) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableMoveColumnTable(true);
    auto serverSettings = TKikimrSettings()
        .SetFeatureFlags(featureFlags)
        .SetWithSampleTables(false)
        .SetEnableTempTables(true);
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
    TKikimrRunner kikimr(serverSettings);
    auto client = kikimr.GetQueryClient();

    {
        auto result = client.ExecuteQuery(Sprintf(R"(
            CREATE TABLE `/Root/Source` (
                Col1 Uint64 NOT NULL,
                Col2 Int32,
                PRIMARY KEY (Col1)
            ) WITH (STORE=%s);
        )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto result = client.ExecuteQuery( R"(
            UPSERT INTO `/Root/Source` (Col1, Col2) VALUES (1, 1), (2, 2);
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    auto settings = NYdb::NQuery::TExecuteQuerySettings()
        .StatsMode(NYdb::NQuery::EStatsMode::Full);

    {
        auto result = client.ExecuteQuery(Sprintf(R"(
            CREATE TABLE `/Root/Destination` (
                PRIMARY KEY (Col1)
            )
            WITH (STORE=%s)
            AS SELECT * FROM `/Root/Source`;
        )", IsOlap ? "COLUMN" : "ROW"), NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetResultSets().empty());

        UNIT_ASSERT(result.GetStats());
        UNIT_ASSERT(result.GetStats()->GetPlan());

        Cerr << "PLAN::" << *result.GetStats()->GetPlan() << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto sink = FindPlanNodeByKv(
            plan,
            "Name",
            "FillTable"
        );

        UNIT_ASSERT(sink.IsDefined());

        UNIT_ASSERT_VALUES_EQUAL(sink["SinkType"], "KqpTableSink");
        UNIT_ASSERT_VALUES_EQUAL(sink["Path"], "/Root/Destination");
        UNIT_ASSERT_VALUES_EQUAL(sink["Table"], "Destination");

        auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        Cerr << stats.DebugString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).updates().rows(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(1).reads().rows(), 2);

        if (IsOlap) {
            // size of serialized may be a little different (because of arrow)
            UNIT_ASSERT_GE(stats.query_phases(0).table_access(0).updates().bytes(), 400);
            UNIT_ASSERT_LE(stats.query_phases(0).table_access(0).updates().bytes(), 500);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(1).reads().bytes(), 40);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).partitions_count(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(1).partitions_count(), 0);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).updates().bytes(), 24);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(1).reads().bytes(), 24);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(0).partitions_count(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access(1).partitions_count(), 1);
        }
    }

    {
        auto result = client.ExecuteQuery( R"(
            $cnt = SELECT COUNT(*) FROM `/Root/Destination`;
            SELECT Ensure($cnt, $cnt == 2, "fail");
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
}

Y_UNIT_TEST_TWIN(UpsertWithReturningStats, UseStreamIndex) {
    auto serverSettings = TKikimrSettings();
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
    TKikimrRunner kikimr(serverSettings);
    auto client = kikimr.GetQueryClient();

    {
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/ReturningDst` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `/Root/ReturningSrc` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto result = client.ExecuteQuery(R"(
            UPSERT INTO `/Root/ReturningSrc` (Key, Value) VALUES (1, "a"), (2, "b"), (3, "c");
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto run = RunReturningQuery(client, R"(
            UPSERT INTO `/Root/ReturningDst`
            SELECT * FROM `/Root/ReturningSrc`
            RETURNING *;
        )", 3);

        AssertReturningSinkNode(run.Plan, UseStreamIndex);
        AssertSingleOperatorName(run.Plan, "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(run.Plan, "Node Type", "TableFullScan"), 1);

        // Both the source read and the destination write stats must be collected.
        AssertTableStats(run.Result, "/Root/ReturningDst", { .ExpectedUpdates = 3 });
        AssertTableStats(run.Result, "/Root/ReturningSrc", { .ExpectedReads = 3 });
    }
}

Y_UNIT_TEST_TWIN(ReturningStatsModes, UseStreamIndex) {
    auto serverSettings = TKikimrSettings();
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
    TKikimrRunner kikimr(serverSettings);
    auto client = kikimr.GetQueryClient();

    {
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/ReturningDst` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `/Root/ReturningSrc` (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto result = client.ExecuteQuery(R"(
            UPSERT INTO `/Root/ReturningSrc` (Key, Value) VALUES (1, "a"), (2, "b"), (3, "c");
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto run = RunReturningQuery(client, R"(
            INSERT INTO `/Root/ReturningDst`
            SELECT * FROM `/Root/ReturningSrc`
            RETURNING *;
        )", 3);
        AssertReturningSinkNode(run.Plan, UseStreamIndex);
        AssertSingleOperatorName(run.Plan, "Insert");
        AssertTableStats(run.Result, "/Root/ReturningDst", { .ExpectedUpdates = 3 });
        AssertTableStats(run.Result, "/Root/ReturningSrc", { .ExpectedReads = 3 });
    }

    {
        auto run = RunReturningQuery(client, R"(
            REPLACE INTO `/Root/ReturningDst`
            SELECT * FROM `/Root/ReturningSrc`
            RETURNING *;
        )", 3);
        AssertReturningSinkNode(run.Plan, UseStreamIndex);
        AssertSingleOperatorName(run.Plan, "Replace");
        AssertTableStats(run.Result, "/Root/ReturningDst", { .ExpectedUpdates = 3 });
        AssertTableStats(run.Result, "/Root/ReturningSrc", { .ExpectedReads = 3 });
    }

    {
        auto run = RunReturningQuery(client, R"(
            UPDATE `/Root/ReturningSrc` SET Value = "x" WHERE Key <= 3 RETURNING *;
        )", 3);
        AssertReturningSinkNode(run.Plan, UseStreamIndex);
        AssertSingleOperatorName(run.Plan, "Upsert");
        // The read-before-write of the UPDATE is collected too.
        AssertTableStats(run.Result, "/Root/ReturningSrc", { .ExpectedReads = 3, .ExpectedUpdates = 3 });
    }

    {
        auto run = RunReturningQuery(client, R"(
            DELETE FROM `/Root/ReturningSrc` WHERE Key <= 3 RETURNING *;
        )", 3);
        AssertReturningSinkNode(run.Plan, UseStreamIndex);
        AssertSingleOperatorName(run.Plan, "Delete");
        // Delete reads each row (read-before-write plus the returned row).
        AssertTableStats(run.Result, "/Root/ReturningSrc", { .ExpectedReads = 6, .ExpectedDeletes = 3 });
    }
}

Y_UNIT_TEST_TWIN(ReturningStatsWithIndex, UseStreamIndex) {
    auto serverSettings = TKikimrSettings();
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
    TKikimrRunner kikimr(serverSettings);
    auto client = kikimr.GetQueryClient();
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    CreateSampleTablesWithIndex(session);

    {
        auto run = RunReturningQuery(client, R"(
            UPSERT INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES
                (10, 10, "A"), (11, 11, "B"), (12, 12, "C")
                RETURNING *;
        )", 3);

        // The plan shape for indexed writes is serializer-dependent (stream-write
        // uses the RBO serializer, legacy uses "Sink" nodes), so only the resulting
        // write stats and the presence of an upsert write are asserted here.
        UNIT_ASSERT(CountPlanNodesByKv(run.Plan, "Name", "Upsert") >= 1);

        // Both the main table write and the secondary index write must be collected.
        AssertTableStats(run.Result, "/Root/SecondaryKeys", { .ExpectedReads = 0, .ExpectedUpdates = 3 });
        AssertTableStats(run.Result, "/Root/SecondaryKeys/Index/indexImplTable", { .ExpectedReads = 0, .ExpectedUpdates = 3 });
    }

    {
        auto run = RunReturningQuery(client, R"(
            UPSERT INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES
                (10, 10, "A"), (11, 11, "B"), (12, 20, "C")
                RETURNING *;
        )", 3);

        // The plan shape for indexed writes is serializer-dependent (stream-write
        // uses the RBO serializer, legacy uses "Sink" nodes), so only the resulting
        // write stats and the presence of an upsert write are asserted here.
        UNIT_ASSERT(CountPlanNodesByKv(run.Plan, "Name", "Upsert") >= 1);

        // Both the main table write and the secondary index write must be collected.
        AssertTableStats(run.Result, "/Root/SecondaryKeys", { .ExpectedReads = 3, .ExpectedUpdates = 3 });
        AssertTableStats(run.Result, "/Root/SecondaryKeys/Index/indexImplTable", { .ExpectedReads = 0, .ExpectedUpdates = 1, .ExpectedDeletes = 1 });
    }
}

Y_UNIT_TEST_TWIN(ReturningStatsNeedsLookup, UseStreamIndex) {
    auto serverSettings = TKikimrSettings();
    serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
    TKikimrRunner kikimr(serverSettings);
    auto client = kikimr.GetQueryClient();

    {
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/ReturningExtra` (
                Key Uint64 NOT NULL,
                Value String,
                Extra String,
                PRIMARY KEY (Key)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        auto result = client.ExecuteQuery(R"(
            UPSERT INTO `/Root/ReturningExtra` (Key, Value, Extra) VALUES (1, "a", "old_extra");
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    // Extra is not written by the UPDATE, so RETURNING it requires reading the row.
    auto run = RunReturningQuery(client, R"(
        UPDATE `/Root/ReturningExtra` SET Value = "b" WHERE Key = 1 RETURNING Key, Value, Extra;
    )", 1);

    AssertReturningSinkNode(run.Plan, UseStreamIndex);
    AssertSingleOperatorName(run.Plan, "Upsert");

    NYdb::TResultSetParser parser(run.Result.GetResultSets()[0]);
    UNIT_ASSERT(parser.TryNextRow());
    auto optionalValue = parser.ColumnParser(1).GetOptionalString();
    UNIT_ASSERT(optionalValue);
    UNIT_ASSERT_VALUES_EQUAL(*optionalValue, "b");
    auto optionalExtra = parser.ColumnParser(2).GetOptionalString();
    UNIT_ASSERT(optionalExtra);
    UNIT_ASSERT_VALUES_EQUAL(*optionalExtra, "old_extra");

    // RETURNING a column that is not written ("Extra") requires reading the row.
    // In both modes this adds a lookup read next to the single-row write.
    AssertTableStats(run.Result, "/Root/ReturningExtra", { .ExpectedUpdates = 1 });
    AssertTableStats(run.Result, "/Root/ReturningExtra", { .ExpectedReads = 2 });
}

} // suite

} // namespace NKqp
} // namespace NKikimr
