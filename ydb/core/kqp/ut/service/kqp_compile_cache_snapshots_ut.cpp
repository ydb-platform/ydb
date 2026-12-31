#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/compile_cache/types.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/opt/rbo/kqp_plan_observer.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_context.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/ut/common/kqp_compile_cache_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_replay_test_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <library/cpp/json/json_reader.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <util/generic/size_literals.h>

namespace NKikimr::NKqp {

namespace {

const TString Query = "SELECT id, name FROM `/Root/foo` WHERE name = '3_name';";

struct TTestPeepholeFragment : TPeepholeResult {
    // Two fragments exceed the service's 64 MiB budget.
    ui64 ByteSize() const override { return 40ull << 20; }
};

TKikimrSettings MakeSettings(bool compileCacheV2, bool readCommitted, ui32 cacheSize,
    std::shared_ptr<IQueryReplayBackendFactory> replayFactory) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(compileCacheV2);
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
    DisableRowTableDmlFallbacks(*appConfig.MutableTableServiceConfig());
    appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(readCommitted);
    appConfig.MutableTableServiceConfig()->SetCompileQueryCacheSize(cacheSize);
    appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
    appConfig.MutableTableServiceConfig()->SetQueryReplayCacheUploadTTLSec(0);
    return TKikimrSettings(appConfig).SetUseRealThreads(false).SetWithSampleTables(false)
        .SetQueryReplayBackendFactory(std::move(replayFactory));
}

// The RBO hook supplies pre-CBO graphs. The event observer can delay delivery to the compile service.
struct TPreCboFixture {
    explicit TPreCboFixture(bool compileCacheV2, bool readCommitted = true, ui32 cacheSize = 100,
        std::shared_ptr<IQueryReplayBackendFactory> replayFactory = {})
        : TPreCboFixture(MakeSettings(compileCacheV2, readCommitted, cacheSize, std::move(replayFactory)))
    {}

    explicit TPreCboFixture(const TKikimrSettings& settings, bool mockOptimizer = true)
        : Kikimr(settings)
        , Runtime(*Kikimr.GetTestServer().GetRuntime())
        , TableServiceConfig(settings.AppConfig.GetTableServiceConfig())
    {
        UNIT_ASSERT(Kikimr.RunCall([&] {
            auto session = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            return session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/foo` (id Int64 NOT NULL, name String, PRIMARY KEY (id));
            )").GetValueSync().IsSuccess();
        }));

        Edge = Runtime.AllocateEdgeActor();
        // Requests go to the actor itself, not the service id: a service id takes an extra hop, and a
        // held response released later would overtake them.
        ServiceActor = Runtime.GetLocalServiceId(MakeKqpCompileServiceID(Runtime.GetNodeId(0)));
        RboHook = [this](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
            if (input.EnablePreCboCache) {
                output.PreCboGraph = EchoInput ? input.PreCboGraph : Output;
                output.ShouldInvalidateInputGraph = RejectInput && bool(input.PreCboGraph);
            }
        };
        Observer = Runtime.AddObserver<TEvKqp::TEvCompileResponse>([this](TEvKqp::TEvCompileResponse::TPtr& ev) {
            if (ev->Recipient != ServiceActor) {
                return;
            }
            ++Compilations;
            if (Replay) {
                ev->Get()->ReplayMessage = Replay;
            }
            if (HoldNext) {
                HoldNext = false;
                Held = ev.Release();
            }
        });
        UNIT_ASSERT(!NTesting::RboCacheHook);
        if (mockOptimizer) {
            NTesting::RboCacheHook = &RboHook;
        }
    }

    ~TPreCboFixture() {
        NTesting::RboCacheHook = nullptr;
    }

    std::shared_ptr<std::atomic<bool>> Send(const TString& user = "root@builtin", TKqpTempTablesState::TConstPtr tempTables = nullptr,
        const TString& text = Query, bool prepare = false, bool keepInCache = true, TInstant deadline = TInstant::Max(),
        const TKqpQuerySettings& settings = TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY)) {
        auto interest = std::make_shared<std::atomic<bool>>(true);
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", user, text,
            settings, nullptr, TGUCSettings{});
        Runtime.Send(IEventHandle::Create(ServiceActor, Edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(Token(user), "", Nothing(),
            std::move(query), keepInCache, prepare, deadline, nullptr, std::make_shared<TGUCSettings>(), Nothing(),
            interest, Context(), NLWTrace::TOrbit{}, std::move(tempTables))));
        return interest;
    }

    void SendByUid(const TString& uid, const TString& user = "root@builtin", bool usePessimisticLocks = false,
        bool warmup = false, TInstant deadline = TInstant::Max(),
        TGUCSettings::TPtr guc = std::make_shared<TGUCSettings>(), TKqpTempTablesState::TConstPtr tempTables = nullptr) {
        auto request = NActors::MakeEventUnique<TEvKqp::TEvCompileRequest>(Token(user), "", uid,
            Nothing(), true, false, deadline, DbCounters, std::move(guc), Nothing(),
            std::make_shared<std::atomic<bool>>(true), Context());
        request->TempTablesState = std::move(tempTables);
        request->UsePessimisticLocks = usePessimisticLocks;
        request->IsWarmupCompilation = warmup;
        Runtime.Send(IEventHandle::Create(ServiceActor, Edge, request.release()));
    }

    void SendRecompile(const TString& uid, const TString& user = "root@builtin", TQueryCacheRevision stale = {}, bool prepare = false,
        TGUCSettings::TPtr guc = std::make_shared<TGUCSettings>(), bool usePessimisticLocks = false,
        TKqpTempTablesState::TConstPtr tempTables = nullptr, TMaybe<TKqpQueryId> query = {}) {
        auto request = NActors::MakeEventUnique<TEvKqp::TEvRecompileRequest>(Token(user), "", uid,
            std::move(query), prepare, TInstant::Max(), nullptr, std::move(guc), Nothing(),
            std::make_shared<std::atomic<bool>>(true), Context());
        request->TempTablesState = std::move(tempTables);
        request->PreviousPlan = {.Revision = stale, .IsPlanOrigin = bool(stale)};
        request->UsePessimisticLocks = usePessimisticLocks;
        Runtime.Send(IEventHandle::Create(ServiceActor, Edge, request.release()));
    }

    // Bumps a cache-invalidating setting: the compile service clears the cache and its generation.
    // By default changes a field that invalidates the cache.
    void ChangeConfig(const std::function<void(NKikimrConfig::TTableServiceConfig&)>& change = [](auto& config) {
        auto* rm = config.MutableResourceManager();
        rm->SetMkqlHeavyProgramMemoryLimit(rm->GetMkqlHeavyProgramMemoryLimit() + 1);
    }) {
        change(TableServiceConfig);
        auto notification = NActors::MakeEventUnique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *notification->Record.MutableConfig()->MutableTableServiceConfig() = TableServiceConfig;
        Runtime.Send(IEventHandle::Create(ServiceActor, Edge, notification.release()));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(Edge, TDuration::Seconds(30)));
    }

    void SetPgCompatibilityDisabled(bool disabled) {
        auto& appData = Runtime.GetAppData();
        NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
        flags.SetDisablePgCompatibility(disabled);
        appData.UpdateRuntimeFlags(flags);
    }

    TKqpCompileResult::TConstPtr Receive(bool fromCache, TQueryCacheRevision* origin = nullptr) {
        auto response = Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        auto result = response->Get()->CompileResult;
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, Ydb::StatusIds::SUCCESS, result->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Stats.FromCache, fromCache);
        if (origin) {
            *origin = response->Get()->Reuse.PlanOrigin();
        }
        return result;
    }

    Ydb::StatusIds::StatusCode ReceiveStatus() {
        auto response = Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        return response->Get()->CompileResult->Status;
    }

    // Captures the next compile actor response; Release() delivers it.
    void Hold() {
        HoldNext = true;
        TDispatchOptions opts;
        opts.CustomFinalCondition = [&] { return bool(Held); };
        Runtime.DispatchEvents(opts, TDuration::Seconds(30));
        UNIT_ASSERT_C(Held, "Compile response should have been captured");
    }

    void Release() {
        Runtime.Send(Held.Release());
    }

    void ReleaseUncacheable() {
        auto& result = Held->Get<TEvKqp::TEvCompileResponse>()->CompileResult;
        std::const_pointer_cast<TKqpCompileResult>(result)->AllowCache = false;
        Release();
    }

    // The sys view row of `uid`.
    NKikimrKqp::TCompileCacheQueryInfo Row(const TString& uid) {
        auto response = NTest::ListQueryCache(Runtime, 0, "/Root");
        for (const auto& row : response->Get()->Record.GetCacheCacheQueries()) {
            if (row.GetQueryId() == uid) {
                return row;
            }
        }
        UNIT_FAIL("No cache row for " << uid);
        return {};
    }

    static TIntrusiveConstPtr<NACLib::TUserToken> Token(const TString& user) {
        return new NACLib::TUserToken(user, {});
    }

    TIntrusivePtr<TUserRequestContext> Context() const {
        auto context = MakeIntrusive<TUserRequestContext>("snapshots", "/Root", "snapshots");
        context->RBOPlanObserver = PlanObserver;
        return context;
    }

    TKikimrRunner Kikimr;
    TTestActorRuntime& Runtime;
    NKikimrConfig::TTableServiceConfig TableServiceConfig;
    TActorId Edge;
    TActorId ServiceActor;
    std::shared_ptr<IRBOPlanObserver> PlanObserver;
    TKqpDbCountersPtr DbCounters;
    TPreCboGraphPtr Output;
    NTesting::TRboCacheHook RboHook;
    bool EchoInput = false;
    bool RejectInput = false;
    std::optional<TString> Replay;
    bool HoldNext = false;
    size_t Compilations = 0;
    TAutoPtr<IEventHandle> Held;
    TTestActorRuntimeBase::TEventObserverHolder Observer;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpPeepholeCacheCompilation) {
    Y_UNIT_TEST(FragmentPublicationAndInvalidation) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableFeatureFlags()->SetEnableKqpPeepholeCache(true);
        settings.SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        TPreCboFixture f(settings);
        auto client = f.Kikimr.GetQueryClient();
        auto session = f.Kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto executeInSession = [&](const char* sql, NYdb::NQuery::TTxControl tx) {
            auto result = f.Kikimr.RunCall([&] { return session.ExecuteQuery(sql, tx).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        executeInSession("CREATE TEMP TABLE TempFragments (id Int64 NOT NULL, PRIMARY KEY (id));", NYdb::NQuery::TTxControl::NoTx());

        auto setEnabled = [&](bool enabled) {
            auto& appData = f.Runtime.GetAppData();
            NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
            flags.SetEnableKqpPeepholeCache(enabled);
            appData.UpdateRuntimeFlags(flags);
            f.Runtime.Send(f.ServiceActor, f.Edge, new TEvFeatureFlags::TEvChanged());
        };
        const TString selectIds = "SELECT id FROM `/Root/foo` WHERE id > 1;";
        auto sendOneOff = [&](TKqpTempTablesState::TConstPtr tempTables = nullptr) {
            f.Send("root@builtin", std::move(tempTables), selectIds, /*prepare=*/false, /*keepInCache=*/false);
        };

        TString key = "first";
        TVector<bool> hits;
        bool hasLookup = false;
        std::weak_ptr<const TPeepholeResult> lastFragment;
        f.RboHook = [&](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
            hasLookup = bool(input.PeepholeLookup);
            auto fragment = input.PeepholeLookup ? input.PeepholeLookup->Find(key) : nullptr;
            hits.push_back(bool(fragment));
            if (!fragment) {
                fragment = std::make_shared<TTestPeepholeFragment>();
                output.NewPeephole.emplace(key, fragment);
            }
            lastFragment = fragment;
        };

        f.Send();
        const auto firstPlan = f.Receive(false);

        // The next compilation can reuse the fragment even though the full plan was uncacheable.
        key = "uncacheable-plan";
        f.Send("root@builtin", nullptr, selectIds);
        f.Hold();
        f.ReleaseUncacheable();
        UNIT_ASSERT(!f.Receive(false)->AllowCache);
        const auto fragment = lastFragment;
        UNIT_ASSERT(!fragment.expired());
        sendOneOff();
        f.Receive(false);
        UNIT_ASSERT_EQUAL(lastFragment.lock(), fragment.lock());

        // The hook returns a shareable fragment while this query reads a temp table.
        key = "shared";
        executeInSession("SELECT id FROM TempFragments WHERE id > 1;", NYdb::NQuery::TTxControl::BeginTx().CommitTx());
        UNIT_ASSERT(hasLookup);
        const auto shared = lastFragment;
        UNIT_ASSERT(!shared.expired());
        f.Send("root@builtin", nullptr, "SELECT name FROM `/Root/foo` WHERE id > 1;");
        f.Receive(false);
        UNIT_ASSERT_EQUAL(lastFragment.lock(), shared.lock());

        // A different query can reuse a fragment published by a recompile with changed settings.
        key = "override";
        auto guc = std::make_shared<TGUCSettings>();
        guc->Set("search_path", "custom");
        f.SendRecompile(firstPlan->Uid, "root@builtin", {}, false, guc);
        UNIT_ASSERT(f.Receive(false)->Query->DecodeGUCSettings() == *guc);
        UNIT_ASSERT(hasLookup);
        const auto overrideFragment = lastFragment;
        UNIT_ASSERT(!overrideFragment.expired());
        sendOneOff(NTest::SomeTempTables());
        f.Receive(false);
        UNIT_ASSERT_EQUAL(lastFragment.lock(), overrideFragment.lock());
        UNIT_ASSERT_EQUAL(hits, (TVector<bool>{false, false, true, false, true, false, true}));

        // Hold one response across a flag restart. Other queries can finish while it is held.
        key = "pending";
        sendOneOff();
        f.Hold();
        const auto pending = lastFragment;
        UNIT_ASSERT(!pending.expired());
        setEnabled(false);
        UNIT_ASSERT(overrideFragment.expired());
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), firstPlan);
        f.Send("root@builtin", nullptr, "SELECT id FROM `/Root/foo` WHERE id = 42;");
        f.Receive(false);
        UNIT_ASSERT(lastFragment.expired());
        setEnabled(true);
        f.Release();
        f.Receive(false);
        UNIT_ASSERT(pending.expired());

        sendOneOff();
        f.Receive(false);
        UNIT_ASSERT(!hits.back());
        UNIT_ASSERT(!lastFragment.expired());

        // Removing the table service section invalidates both the fragment and the cached plan.
        f.Runtime.Send(f.ServiceActor, f.Edge, new NConsole::TEvConsole::TEvConfigNotificationRequest());
        UNIT_ASSERT(f.Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(f.Edge, TDuration::Seconds(30)));
        UNIT_ASSERT(lastFragment.expired());
        f.Send();
        f.Receive(false);
    }
}

Y_UNIT_TEST_SUITE(KqpCompileCacheSnapshots) {

    Y_UNIT_TEST(NativeFrontendReusesPhysicalPlan) {
        struct TFrontendObserver final : IRBOPlanObserver {
            bool Native = false;
            TString FallbackReason;

            void OnFrontendSelected(bool native, TStringBuf reason) noexcept override {
                Native = native;
                if (reason) {
                    FallbackReason = reason;
                }
            }
            void OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot&) noexcept override {}
            void OnPlanSerializationFailed(TStringBuf) noexcept override {}
        };

        auto settings = MakeSettings(true, true, 100, {});
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(true);
        config->SetEnableNewRboPreCboSnapshot(true);
        TPreCboFixture f(settings, /*mockOptimizer=*/false);
        const auto frontend = std::make_shared<TFrontendObserver>();
        f.PlanObserver = frontend;

        f.Send();
        const auto plan = f.Receive(false);
        UNIT_ASSERT(plan->UsedNewRbo);
        UNIT_ASSERT_C(frontend->Native, frontend->FallbackReason);
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), plan);
    }

    Y_UNIT_TEST_TWIN(RestoresPreparedGraphAfterMetadataFailure, LegacyFallback) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRboPreCboSnapshot(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(LegacyFallback);
        TPreCboFixture f(settings, /*mockOptimizer=*/false);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(counters.CompileQueryCacheVersion->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphEnabled->Val(), 1);
        auto samples = [](const ::NMonitoring::THistogramPtr& histogram) {
            const auto snapshot = histogram->Snapshot();
            ui64 total = 0;
            for (ui32 i = 0; i < snapshot->Count(); ++i) {
                total += snapshot->Value(i);
            }
            return total;
        };
        const auto coldSamples = samples(counters.WithoutPreCboGraphDuration);
        const auto coldCpu = counters.WithoutPreCboGraphCpuTimeUs->Val();

        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        f.Hold();
        const auto graph = f.Held->Get<TEvKqp::TEvCompileResponse>()->CacheOutput.PreCboGraph;
        UNIT_ASSERT(graph && !graph->Serialized.empty());
        const auto coldCpuUs = f.Held->Get<TEvKqp::TEvCompileResponse>()->Stats.CpuTimeUs;
        f.Release();
        const auto uid = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.WithoutPreCboGraphDuration), coldSamples + 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.WithoutPreCboGraphCpuTimeUs->Val(), coldCpu + coldCpuUs);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphs->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBytes->Val(), graph->ByteSize());
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphStored->Val(), 1);

        {
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            bool injected = false;
            auto failMetadata = f.Runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](auto& ev) {
                auto& result = *ev->Get()->Request;
                for (auto& entry : result.ResultSet) {
                    if (!injected && entry.Status == TNavigate::EStatus::Ok && entry.Path == SplitPath("/Root/foo")) {
                        injected = true;
                        entry.Status = TNavigate::EStatus::LookupError;
                        ++result.ErrorCount;
                    }
                }
            });
            f.SendByUid(uid);
            if (LegacyFallback) {
                f.Hold();
                f.ReleaseUncacheable();
                const auto fallback = f.Receive(false);
                UNIT_ASSERT(!fallback->UsedNewRbo);
                UNIT_ASSERT_VALUES_EQUAL(fallback->Uid, uid);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::UNAVAILABLE);
            }
            UNIT_ASSERT(injected);
        }
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Attempts", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Rejected", true)->Val(), 0);

        f.SendByUid(uid);
        f.Hold();
        // The restored compilation hands back the cached graph itself, not a new serialization.
        UNIT_ASSERT_EQUAL(f.Held->Get<TEvKqp::TEvCompileResponse>()->CacheOutput.PreCboGraph, graph);
        const auto warmCpuUs = f.Held->Get<TEvKqp::TEvCompileResponse>()->Stats.CpuTimeUs;
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Attempts", true)->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphStored->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.PreCboGraphDuration), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphCpuTimeUs->Val(), warmCpuUs);
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.WithoutPreCboGraphDuration), coldSamples + 1 + LegacyFallback);
    }

    Y_UNIT_TEST(GraphOutcomesByDatabase) {
        TPreCboFixture f(true);
        f.DbCounters = MakeIntrusive<TKqpDbCounters>();
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto uid = f.Receive(false)->Uid;

        f.SendByUid(uid);
        f.Receive(false);
        f.RejectInput = true;
        f.Output.reset();
        f.SendByUid(uid);
        f.Receive(false);
        f.SendByUid(uid);
        f.Receive(true);
        f.SendByUid(uid, "other@builtin");
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // Check the counters exported by the system view processor after the node-to-DB round trip.
        NSysView::TDbServiceCounters proto;
        f.DbCounters->ToProto(proto);
        auto group = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto ydb = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TKqpDbCounters exported(ydb, group);
        exported.FromProto(proto);
        UNIT_ASSERT_VALUES_EQUAL(ydb->GetNamedCounter("name", "table.query.compilation.cache_hits", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ydb->GetNamedCounter("name", "table.query.compilation.cache_misses", true)->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("Compilation/PreCboGraph/Attempts", true)->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("Compilation/PreCboGraph/Rejected", true)->Val(), 1);
    }

    Y_UNIT_TEST(GraphBudgetRejectionKeepsPlan) {
        TPreCboFixture f(true);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBudgetBytes->Val(), 64_MB);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>(65_MB);
        f.Send();
        const auto uid = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBudgetRejected->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphStored->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Rejected", true)->Val(), 0);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);
    }

    // The optimizer's answer decides the record: the same graph keeps it, a new one replaces it,
    // none stores the plan.
    Y_UNIT_TEST(PublishRules) {
        TPreCboFixture f(true);

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto cold = f.Receive(false);
        const TString uid = cold->Uid;

        // Echo only what reaches RBO on resume. The service must keep the original publication.
        f.Output.reset();
        f.EchoInput = true;
        const auto insertedAt = f.Row(uid).GetLastAccessedAt();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        f.Send("root@builtin", nullptr, Query, /*prepare=*/false, /*keepInCache=*/false);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        const auto reused = f.Row(uid);
        UNIT_ASSERT_VALUES_EQUAL(reused.GetCompiledQueryAt(), cold->CompiledAt.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(reused.GetLastAccessedAt(), insertedAt);
        UNIT_ASSERT_VALUES_EQUAL(reused.GetAccessCount(), 2);
        f.EchoInput = false;

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto replaced = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(replaced->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetCompiledQueryAt(), replaced->CompiledAt.MicroSeconds());

        f.Output = nullptr;
        f.Send();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        f.Send();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);

        // A graph record counts its uses like a plan: one per served request.
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 5);
        f.SendRecompile(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 5);
    }

    // EXECUTE_PREPARED sends only the uid: a graph record is compiled under its uid and query, and
    // only for its own user.
    Y_UNIT_TEST_TWIN(SnapshotByUid, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(!CompileCacheV2)->Uid, uid);
        f.SendRecompile(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);

        if (CompileCacheV2) {
            UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 2);
            f.SendByUid(uid, "other@builtin");
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
            f.SendRecompile(uid, "other@builtin");
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        }
    }

    Y_UNIT_TEST(SnapshotSurvivesErrorsBeforeRestore) {
        TPreCboFixture f(true, /*readCommitted=*/false);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 1);

        f.SendByUid(uid, "root@builtin", /*usePessimisticLocks=*/true);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 1);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 2);

        f.SendByUid(uid, "root@builtin", false, false, TInstant::MicroSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 2);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 3);
    }

    Y_UNIT_TEST_TWIN(FailedSnapshotCompilationEvictsSource, LegacyFallback) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableFeatureFlags()->SetEnableKqpPeepholeCache(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(LegacyFallback);
        TPreCboFixture f(settings);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        // An interrupted compilation keeps the graph: a request queued behind it resumes from the graph.
        const auto resumed = counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true);
        for (auto status : {Ydb::StatusIds::TIMEOUT, Ydb::StatusIds::CANCELLED}) {
            const auto before = resumed->Val();
            bool interrupted = false;
            f.RboHook = [graph = f.Output, status, &interrupted](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
                if (input.PreCboGraph == graph && !std::exchange(interrupted, true)) {
                    ythrow NYql::TErrorException(NYql::YqlStatusFromYdbStatus(status)) << "test interruption";
                }
                output.PreCboGraph = input.PreCboGraph;
            };
            f.SendByUid(uid);
            f.Hold();
            f.Send();
            f.Release();
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
            UNIT_ASSERT_VALUES_EQUAL(resumed->Val(), before + 1);
        }

        const auto beforeRejection = resumed->Val();
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Rejected", true)->Val(), 0);
        f.RboHook = [](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
            if (input.PreCboGraph) {
                output.NewPeephole.emplace("failed-rbo", std::make_shared<TTestPeepholeFragment>());
                output.ShouldInvalidateInputGraph = true;
                ythrow yexception() << "test compilation failure with a rejected graph";
            }
        };
        if (LegacyFallback) {
            // The legacy retry serves the request queued behind it as well.
            f.SendByUid(uid);
            f.Hold();
            const auto* response = f.Held->Get<TEvKqp::TEvCompileResponse>();
            UNIT_ASSERT(!response->CompileResult->UsedNewRbo);
            UNIT_ASSERT(response->CacheOutput.NewPeephole.empty());
            f.Send();
            f.ReleaseUncacheable();
            const auto plan = f.Receive(false);
            UNIT_ASSERT(!plan->UsedNewRbo);
            UNIT_ASSERT_EQUAL(f.Receive(false), plan);
        } else {
            f.Send();
            f.Hold();
            f.Send(); // This text request has already found the graph when the held failure invalidates it.
            f.Release();
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::INTERNAL_ERROR);
            f.Receive(false);
        }
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Rejected", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resumed->Val(), beforeRejection);
        f.SendByUid(uid);
        if (LegacyFallback) {
            // The uncacheable fallback result keeps the query under the UID of the rejected graph.
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
            f.Send();
            UNIT_ASSERT_UNEQUAL(f.Receive(false)->Uid, uid);
        }
    }

    Y_UNIT_TEST(FailedRecompileFromTextEvictsRejectedGraph) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        auto response = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        const TString uid = response->Get()->CompileResult->Uid;
        const auto rejected = response->Get()->Reuse.PlanOrigin();
        UNIT_ASSERT(rejected);

        // A successful recompile compiles the text, not the rejected graph, and its fresh graph replaces it.
        TPreCboGraphPtr lastInput;
        f.RboHook = [&](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
            lastInput = input.PreCboGraph;
            output.PreCboGraph = f.Output;
        };
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.SendRecompile(uid, "root@builtin", rejected);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT(!lastInput);
        f.SendByUid(uid);
        auto fresh = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        UNIT_ASSERT_EQUAL(lastInput, f.Output);
        const auto revision = fresh->Get()->Reuse.PlanOrigin();
        UNIT_ASSERT(revision && revision != rejected);

        // A failed recompile from text keeps the graph after an interruption or an unavailable node, and
        // evicts it after any other error.
        for (auto status : {Ydb::StatusIds::TIMEOUT, Ydb::StatusIds::CANCELLED, Ydb::StatusIds::UNAVAILABLE, Ydb::StatusIds::SCHEME_ERROR}) {
            f.RboHook = [status](const TOptimizerInput& input, TOptimizerCacheOutput&) {
                if (!input.PreCboGraph) {
                    ythrow NYql::TErrorException(NYql::YqlStatusFromYdbStatus(status)) << "test recompile from text";
                }
            };
            f.SendRecompile(uid, "root@builtin", revision);
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), status);
        }
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(FailedRecompileEvictsOnlyRejectedPhysicalPlan) {
        TPreCboFixture f(true);
        f.Send();
        TQueryCacheRevision firstRevision, replacementRevision;
        const auto first = f.Receive(false, &firstRevision);
        f.SendRecompile(first->Uid, "root@builtin", firstRevision);
        const auto replacement = f.Receive(false, &replacementRevision);
        UNIT_ASSERT_VALUES_EQUAL(first->Uid, replacement->Uid);
        UNIT_ASSERT(first != replacement);
        // A recompile replaces only the plan it rejected, not a newer one.
        f.SendRecompile(first->Uid, "root@builtin", firstRevision);
        f.Receive(false);
        f.SendByUid(first->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), replacement);

        f.RboHook = [](const TOptimizerInput&, TOptimizerCacheOutput&) {
            ythrow NYql::TErrorException(NYql::YqlStatusFromYdbStatus(Ydb::StatusIds::SCHEME_ERROR)) << "schema changed";
        };
        auto failRecompile = [&](const auto& rejected) {
            f.SendRecompile(first->Uid, "root@builtin", rejected);
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::SCHEME_ERROR);
            f.SendByUid(first->Uid);
        };
        failRecompile(firstRevision);
        UNIT_ASSERT_EQUAL(f.Receive(true), replacement);
        failRecompile(replacementRevision);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // A successful recompile does not bring back a UID erased while it ran.
        f.RboHook = [](const TOptimizerInput&, TOptimizerCacheOutput&) {};
        f.Send();
        TQueryCacheRevision currentRevision;
        const auto current = f.Receive(false, &currentRevision);
        f.SendRecompile(current->Uid, "root@builtin", currentRevision);
        f.Hold();
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            current->Uid, currentRevision, nullptr)));
        f.Release();
        f.Receive(false);
        f.SendByUid(current->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // Unrelated temporary tables do not let an old rejection overwrite a newer publication.
        f.Send("root@builtin", nullptr, "SELECT 46 AS stale_revision;");
        TQueryCacheRevision stale;
        const TString uid = f.Receive(false, &stale)->Uid;
        f.SendRecompile(uid, "root@builtin", stale);
        const auto newer = f.Receive(false);
        f.SendRecompile(uid, "root@builtin", stale, false, std::make_shared<TGUCSettings>(), false, NTest::SomeTempTables());
        TQueryCacheRevision origin;
        f.Receive(false, &origin);
        UNIT_ASSERT(!origin);
        f.SendByUid(uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), newer);
    }

    Y_UNIT_TEST(PhysicalPlanPrepareRetriesAfterConfigChange) {
        TPreCboFixture f(true);
        f.Send();
        TQueryCacheRevision firstRevision;
        const auto first = f.Receive(false, &firstRevision);
        f.SendRecompile(first->Uid, "root@builtin", firstRevision, /*prepare=*/true);
        f.Hold();

        f.ChangeConfig();
        f.Release();

        const auto prepared = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(prepared->Uid, first->Uid);
        f.SendByUid(prepared->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);

        // A request that arrives after the change does not share a compilation started before it: it
        // compiles under the new configuration, and only its result is published.
        const TString text = "SELECT 44 AS after_config_change;";
        f.Send("root@builtin", nullptr, text);
        f.Hold();
        f.ChangeConfig();
        f.Send("root@builtin", nullptr, text);
        f.Release();
        const auto stale = f.Receive(false);
        const auto fresh = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(fresh, stale);
        f.SendByUid(stale->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.Send("root@builtin", nullptr, text);
        UNIT_ASSERT_EQUAL(f.Receive(true), fresh);
    }

    Y_UNIT_TEST(QueuedPrepareDiscardsSourceOnConfigChange) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableTableServiceConfig()->SetCompileMaxActiveRequests(1);
        TPreCboFixture f(settings);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString old = f.Receive(false)->Uid;

        f.Send("root@builtin", nullptr, "SELECT 42 AS occupy_compiler;");
        f.Hold();
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        f.Row(old); // The PREPARE has looked up the graph and is queued.
        f.ChangeConfig();
        size_t compilations = 0;
        bool resumed = false;
        f.RboHook = [&](const TOptimizerInput& input, TOptimizerCacheOutput&) {
            ++compilations;
            resumed |= bool(input.PreCboGraph);
        };
        f.Release();
        f.Receive(false);
        const auto prepared = f.Receive(false);
        UNIT_ASSERT(!resumed);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 1);
        UNIT_ASSERT_VALUES_UNEQUAL(prepared->Uid, old);
        f.SendByUid(prepared->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
        f.SendByUid(old);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(RecompileWithDifferentSettingsPreservesPhysicalPlan) {
        TPreCboFixture f(true, /*readCommitted=*/false);
        f.Send();
        TQueryCacheRevision revision;
        const auto prepared = f.Receive(false, &revision);

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto guc = std::make_shared<TGUCSettings>();
        guc->Set("search_path", "custom");
        f.SendRecompile(prepared->Uid, "root@builtin", revision, false, guc);
        const auto result = f.Receive(false);
        UNIT_ASSERT(result->Query->DecodeGUCSettings() == *guc);
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);

        f.SendRecompile(prepared->Uid, "root@builtin", revision, false, guc, /*usePessimisticLocks=*/true);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::BAD_REQUEST);
        f.SendByUid(prepared->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
    }

    Y_UNIT_TEST(DifferentExecutionSettingsPreservePreparedSnapshot) {
        TPreCboFixture f(true, /*readCommitted=*/true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto prepared = f.Receive(false);
        const TString uid = prepared->Uid;
        f.Output = nullptr;

        f.SendByUid(uid, "root@builtin", /*usePessimisticLocks=*/true);
        const auto rc = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(rc->Uid, uid);
        UNIT_ASSERT(rc->Query->Settings().UsePessimisticLocks);

        auto guc = std::make_shared<TGUCSettings>();
        guc->Set("search_path", "custom");
        f.SendByUid(uid, "root@builtin", false, false, TInstant::Max(), guc);
        const auto custom = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(custom->Uid, uid);
        UNIT_ASSERT(custom->Query->DecodeGUCSettings() == *guc);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetCompiledQueryAt(), prepared->CompiledAt.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 3);

        // A private plan was not compiled from the shared graph: rejecting it leaves the graph in place.
        f.SendByUid(uid, "root@builtin", /*usePessimisticLocks=*/true);
        const auto privatePlan = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            uid, privatePlan->Get()->Reuse.PlanOrigin(), nullptr)));
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetCompiledQueryAt(), prepared->CompiledAt.MicroSeconds());

        f.SendByUid(uid);
        const auto normal = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(normal->Uid, uid);
        UNIT_ASSERT(!normal->Query->Settings().UsePessimisticLocks);
        UNIT_ASSERT(normal->Query->DecodeGUCSettings() == prepared->Query->DecodeGUCSettings());
        f.Send();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);
    }

    Y_UNIT_TEST(PgModeChangeRecompilesPreparedSnapshot) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto prepared = f.Receive(false);
        const bool disablePg = !prepared->Query->DisablePgCompatibility();
        f.SetPgCompatibilityDisabled(disablePg);

        f.Output = nullptr;
        f.SendByUid(prepared->Uid, "root@builtin", /*usePessimisticLocks=*/true);
        const auto privatePlan = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(privatePlan->Query->DisablePgCompatibility(), disablePg);
        UNIT_ASSERT(privatePlan->Query->Settings().UsePessimisticLocks);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(prepared->Uid).GetCompiledQueryAt(), prepared->CompiledAt.MicroSeconds());

        f.SendByUid(prepared->Uid);
        const auto replacement = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(replacement->Uid, prepared->Uid);
        UNIT_ASSERT_VALUES_EQUAL(replacement->Query->DisablePgCompatibility(), disablePg);
        UNIT_ASSERT(!replacement->Query->Settings().UsePessimisticLocks);
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), replacement);
    }

    Y_UNIT_TEST_TWIN(LatePgRevalidationByCacheVersion, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        f.Send();
        const auto first = f.Receive(false);
        const bool mode = first->Query->DisablePgCompatibility();
        f.SetPgCompatibilityDisabled(!mode);
        f.SendByUid(first->Uid);
        f.Hold();

        // The two PG modes have distinct queue keys but target the same prepared UID.
        f.SetPgCompatibilityDisabled(mode);
        f.SendRecompile(first->Uid);
        const auto replacement = f.Receive(false);
        f.Release();
        const auto late = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(late->Query->DisablePgCompatibility(), !mode);
        // V1 replaces by UID in completion order. V2 rejects the stale write.
        f.SetPgCompatibilityDisabled(CompileCacheV2 ? mode : !mode);
        f.SendByUid(first->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), CompileCacheV2 ? replacement : late);
    }

    Y_UNIT_TEST(CountsClientsSharingSnapshotCompilation) {
        TPreCboFixture f(true);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        const auto insertedAt = f.Row(uid).GetLastAccessedAt();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        f.SendByUid(uid, "root@builtin", /*usePessimisticLocks=*/false, /*warmup=*/true);
        f.Hold();
        f.Send("root@builtin", nullptr, Query, /*prepare=*/false, /*keepInCache=*/false);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 1);
        f.Release();

        const auto plan = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(plan->Uid, uid);
        UNIT_ASSERT_EQUAL(f.Receive(false), plan);
        UNIT_ASSERT_EQUAL(f.Receive(false), plan);
        const auto reused = f.Row(uid);
        UNIT_ASSERT_VALUES_EQUAL(reused.GetAccessCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Attempts", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 1);
        UNIT_ASSERT_GT(reused.GetLastAccessedAt(), insertedAt);
    }

    // A session with temp tables neither takes nor stores a graph: it compiles from scratch.
    Y_UNIT_TEST(TempTablesPreservePreparedSnapshot) {
        TPreCboFixture f(true);

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        f.Output = nullptr;
        f.Send("root@builtin", NTest::SomeTempTables());
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 2);

        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        f.Send();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);
    }

    // A session takes only plans from the cache: with a graph record the query is compiled again.
    Y_UNIT_TEST_TWIN(SessionSkipsSnapshot, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto ydb = GetServiceCounters(f.Runtime.GetAppData().Counters, "ydb");
        auto hits = ydb->GetNamedCounter("name", "table.query.compilation.cache_hits", true);
        auto misses = ydb->GetNamedCounter("name", "table.query.compilation.cache_misses", true);
        const auto initialHits = hits->Val();
        const auto initialMisses = misses->Val();

        auto fromCache = [&] {
            auto result = f.Kikimr.RunCall([&] {
                auto settings = NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Basic);
                return f.Kikimr.GetQueryClient().ExecuteQuery(Query, NYdb::NQuery::TTxControl::NoTx(), settings)
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetStats()->GetCompilation()->IsFromCache();
        };
        UNIT_ASSERT(!fromCache());
        UNIT_ASSERT_VALUES_EQUAL(misses->Val(), initialMisses + 1);
        // V2 finds a graph on both lookups, then stores the physical plan for the next request.
        f.Output.reset();
        UNIT_ASSERT_VALUES_EQUAL(fromCache(), !CompileCacheV2);
        UNIT_ASSERT(fromCache());
        UNIT_ASSERT_VALUES_EQUAL(hits->Val(), initialHits + (CompileCacheV2 ? 1 : 2));
        UNIT_ASSERT_VALUES_EQUAL(misses->Val(), initialMisses + (CompileCacheV2 ? 2 : 1));
    }

    // The graph a compilation resumed from goes away before the compilation ends: by eviction, TTL
    // expiry, a configuration change or an invalidation. The clients get their plan, the UID does not
    // come back, and a request waiting behind it is not served by the lost graph.
    Y_UNIT_TEST(SourceLostDuringGraphCompilation) {
        auto settings = MakeSettings(true, /*readCommitted=*/true, /*cacheSize=*/1, {});
        settings.AppConfig.MutableTableServiceConfig()->SetCompileQueryCacheTTLSec(10);
        TPreCboFixture f(settings);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        // Eviction: the request queued behind compiles the text under a new UID.
        f.SendByUid(uid);
        f.Hold();
        f.Send("root@builtin", nullptr, "SELECT 43 AS evict_snapshot;");
        f.Receive(false);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.Send();
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_UNEQUAL(f.Receive(false)->Uid, uid);

        // Publishes a graph for the text; returns the response that carries its UID and revision.
        auto publishGraph = [&](const TString& text) {
            f.Output = std::make_shared<NTest::TFakePreCboGraph>();
            f.Send("root@builtin", nullptr, text);
            auto response = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge, TDuration::Seconds(30));
            f.Output = nullptr;
            return response;
        };
        size_t compilations = 0;
        f.RboHook = [&](const TOptimizerInput&, TOptimizerCacheOutput& output) {
            ++compilations;
            output.PreCboGraph = f.Output;
        };

        // TTL expiry.
        const TString expiring = publishGraph("SELECT id FROM `/Root/foo` WHERE id = 1;")->Get()->CompileResult->Uid;
        f.SendByUid(expiring);
        f.Hold();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(11));
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, expiring);
        f.SendByUid(expiring);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // Configuration change: the queued request shares the stale result, and nothing is published.
        const TString changed = "SELECT id FROM `/Root/foo` WHERE id = 2;";
        const TString stale = publishGraph(changed)->Get()->CompileResult->Uid;
        compilations = 0;
        f.SendByUid(stale);
        f.Hold();
        f.Send("root@builtin", nullptr, changed);
        f.ChangeConfig();
        f.Release();
        const auto plan = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(plan->Uid, stale);
        UNIT_ASSERT_EQUAL(f.Receive(false), plan);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 1);
        f.SendByUid(stale);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.Send("root@builtin", nullptr, changed);
        UNIT_ASSERT_VALUES_UNEQUAL(f.Receive(false)->Uid, stale);

        // Invalidation under a PREPARE: it restarts from the text, but not past its deadline.
        const TString prepared = "SELECT id FROM `/Root/foo` WHERE id = 3;";
        auto published = publishGraph(prepared);
        const TString invalidated = published->Get()->CompileResult->Uid;
        const auto deadline = f.Runtime.GetCurrentTime() + TDuration::Minutes(1);
        f.Send("root@builtin", nullptr, prepared, /*prepare=*/true, /*keepInCache=*/true, deadline);
        f.Hold();
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            invalidated, published->Get()->Reuse.PlanOrigin(), nullptr)));
        f.Runtime.AdvanceCurrentTime(TDuration::Minutes(2));
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::TIMEOUT);
        f.SendByUid(invalidated);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    // A graph exists only for a new-RBO compilation: its restores use the new RBO without a rollout draw,
    // or the first draw for the YQL optimizer would replace the graph with a plan for good.
    Y_UNIT_TEST(GraphRestoreSkipsRolloutDraw) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableTableServiceConfig()->SetNewRBORolloutRatio(0.5);
        TPreCboFixture f(settings);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        TString uid;
        for (int i = 0; uid.empty() && i < 64; ++i) {
            f.Send("root@builtin", nullptr, TStringBuilder() << "SELECT id FROM `/Root/foo` WHERE id = " << i << ";");
            const auto result = f.Receive(false);
            if (result->UsedNewRbo) {
                uid = result->Uid;
            }
        }
        UNIT_ASSERT(!uid.empty());
        f.EchoInput = true;
        for (int i = 0; i < 30; ++i) {
            f.SendByUid(uid);
            UNIT_ASSERT(f.Receive(false)->UsedNewRbo);
        }
    }

    Y_UNIT_TEST_TWIN(ZeroTtlKeepsPreparedQuery, CompileCacheV2) {
        auto settings = MakeSettings(CompileCacheV2, true, 100, {});
        settings.AppConfig.MutableTableServiceConfig()->SetCompileQueryCacheTTLSec(0);
        TPreCboFixture f(settings);
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        const auto plan = f.Receive(false);
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        f.SendByUid(plan->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), plan);
    }

    // The capacity and the TTL follow the configuration without a restart; a TTL turned off stops the
    // sweep timer instead of rescheduling it with no delay.
    Y_UNIT_TEST(CacheLimitsFollowConfig) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.AppConfig.MutableTableServiceConfig()->SetCompileQueryCacheTTLSec(10);
        TPreCboFixture f(settings);
        const auto publish = [&](const TString& text) {
            f.Send("root@builtin", nullptr, text);
            return f.Receive(false)->Uid;
        };
        const TString older = publish("SELECT 1;");
        const TString newer = publish("SELECT 2;");
        f.ChangeConfig([](auto& config) { config.SetCompileQueryCacheSize(1); });
        f.SendByUid(older);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.SendByUid(newer);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, newer);

        f.ChangeConfig([](auto& config) { config.SetCompileQueryCacheTTLSec(0); });
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(11));
        f.SendByUid(newer);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, newer);

        f.ChangeConfig([](auto& config) { config.SetCompileQueryCacheTTLSec(2); });
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(3));
        f.SendByUid(newer);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    // A V1 node may receive a text-only entry from a V2 node during warmup.
    Y_UNIT_TEST_TWIN(UncacheableWarmupDoesNotRetryPrepare, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        size_t compilations = 0;
        auto count = f.Runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](const auto& ev) {
            if (ev->Recipient == f.ServiceActor && ev->Get()->CompileResult->Query
                && ev->Get()->CompileResult->Query->Text() == Query) {
                ++compilations;
                std::const_pointer_cast<TKqpCompileResult>(ev->Get()->CompileResult)->AllowCache = false;
            }
        });
        auto event = NActors::MakeEventUnique<TEvKqp::TEvQueryRequest>();
        event->Record.SetUserToken(TPreCboFixture::Token("root@builtin")->SerializeAsString());
        auto& request = *event->Record.MutableRequest();
        request.SetDatabase("/Root");
        request.SetQuery(Query);
        request.SetAction(NKikimrKqp::QUERY_ACTION_PREPARE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        request.SetSyntax(Ydb::Query::SYNTAX_YQL_V1);
        request.SetIsWarmupCompilation(true);
        f.Runtime.Send(IEventHandle::Create(MakeKqpProxyID(f.Runtime.GetNodeId(0)), f.Edge, event.release()));
        auto response = f.Runtime.GrabEdgeEvent<TEvKqp::TEvQueryResponse>(f.Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 1);
    }

    // The UID was published before the session received the result.
    Y_UNIT_TEST_TWIN(QueryIdsAtCapacityOne, ReplaceInPlace) {
        TPreCboFixture f(true, true, /*cacheSize=*/1);
        f.Send("root@builtin", nullptr, "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;", /*prepare=*/true);
        const TString prepared = f.Receive(false)->Uid;
        f.SendByUid(prepared);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, prepared);

        const TString text = "SELECT id FROM `/Root/foo` WHERE id = 1;";
        // Holds the next compile response to a session for this text.
        TString holdText = text;
        TAutoPtr<IEventHandle> held;
        auto hold = f.Runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](TEvKqp::TEvCompileResponse::TPtr& ev) {
            const auto& query = ev->Get()->CompileResult->Query;
            if (!holdText.empty() && ev->Recipient != f.Edge && ev->Recipient != f.ServiceActor && query && query->Text() == holdText) {
                held = ev.Release();
                holdText.clear();
            }
        });
        auto session = f.Runtime.WaitFuture(f.Kikimr.GetTableClient().CreateSession()).GetSession();
        auto execution = session.ExecuteDataQuery(text, NYdb::NTable::TTxControl::BeginTx().CommitTx(),
            NYdb::NTable::TExecDataQuerySettings().KeepInQueryCache(true));
        TDispatchOptions captured;
        captured.CustomFinalCondition = [&] { return bool(held); };
        f.Runtime.DispatchEvents(captured, TDuration::Seconds(30));
        UNIT_ASSERT(held);
        auto changePublication = [&](const TString& other) {
            const auto* response = held->Get<TEvKqp::TEvCompileResponse>();
            const auto& plan = response->CompileResult;
            if (ReplaceInPlace) {
                f.SendRecompile(plan->Uid, TString(plan->Query->UserSid()), response->Reuse.PlanOrigin(), false,
                    std::make_shared<TGUCSettings>(plan->Query->DecodeGUCSettings()), plan->Query->Settings().UsePessimisticLocks);
                TQueryCacheRevision revision;
                UNIT_ASSERT_VALUES_EQUAL(f.Receive(false, &revision)->Uid, plan->Uid);
                UNIT_ASSERT(revision && revision != response->Reuse.Revision);
            } else {
                f.Send("root@builtin", nullptr, other);
                f.Receive(false);
            }
        };
        changePublication("SELECT 43 AS takes_the_slot;");
        f.Runtime.Send(held.Release());
        const auto result = f.Runtime.WaitFuture(execution);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetQuery());

        // The service published the UID. Later eviction does not cause a second PREPARE.
        holdText = "SELECT id FROM `/Root/foo` WHERE id = 2;";
        auto preparation = session.PrepareDataQuery(holdText, NYdb::NTable::TPrepareDataQuerySettings().ReportCostInfo(true));
        f.Runtime.DispatchEvents(captured, TDuration::Seconds(30));
        UNIT_ASSERT(held);
        const auto preparedPlan = held->Get<TEvKqp::TEvCompileResponse>()->CompileResult;
        const TString uid = preparedPlan->Uid;
        changePublication("SELECT 47 AS takes_the_slot_again;");
        f.Runtime.Send(held.Release());
        const auto published = f.Runtime.WaitFuture(preparation);
        UNIT_ASSERT_C(published.IsSuccess(), published.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(published.GetQuery().GetId(), NOperationId::FormatPreparedQueryIdCompat(uid));
        f.SendByUid(uid, TString(preparedPlan->Query->UserSid()));
        if (ReplaceInPlace) {
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        }
    }

    Y_UNIT_TEST(PrepareRetriesOnlyBeforePublication) {
        TPreCboFixture f(true, true, /*cacheSize=*/1);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto session = f.Runtime.WaitFuture(f.Kikimr.GetTableClient().CreateSession()).GetSession();
        AssertSuccessResult(f.Runtime.WaitFuture(session.PrepareDataQuery(Query.c_str())));

        size_t compilations = 0;
        NActors::TBlockEvents<TEvKqp::TEvCompileResponse> compiler(f.Runtime, [&](auto& ev) {
            if (ev->Recipient != f.ServiceActor || !ev->Get()->CompileResult->Query
                || ev->Get()->CompileResult->Query->Text() != Query) {
                return false;
            }
            ev->Get()->Stats.CpuTimeUs = ++compilations * 100;
            return compilations == 1;
        });
        NActors::TBlockEvents<TEvKqp::TEvCompileResponse> reply(f.Runtime, [&](const auto& ev) {
            return ev->Sender == f.ServiceActor && ev->Recipient != f.Edge
                && ev->Get()->CompileResult->Query && ev->Get()->CompileResult->Query->Text() == Query;
        });
        auto prepare = session.PrepareDataQuery(Query.c_str());
        f.Runtime.WaitFor("graph compile", [&] { return !compiler.empty(); }, TDuration::Seconds(30));
        const auto old = compiler.front()->Get()->CompileResult->Uid;
        f.Send("root@builtin", nullptr, "SELECT 43 AS evict_graph;");
        f.Receive(false);
        compiler.Unblock();
        f.Runtime.WaitFor("retried from text", [&] { return !reply.empty(); }, TDuration::Seconds(30));
        const auto* retried = reply.front()->Get();
        UNIT_ASSERT_UNEQUAL(retried->CompileResult->Uid, old);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 2);
        UNIT_ASSERT_VALUES_EQUAL(retried->Stats.CpuTimeUs, 300);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(retried->CompileResult->Uid).GetAccessCount(), 1);

        f.Send("root@builtin", nullptr, "SELECT 44 AS evict_retry;");
        f.Receive(false);
        reply.Stop().Unblock();
        const auto result = f.Runtime.WaitFuture(prepare);
        AssertSuccessResult(result);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 2);
    }

    Y_UNIT_TEST_TWIN(PrepareRetryAfterTwoConfigChanges, FreshWaiter) {
        TPreCboFixture f(true);
        size_t compilations = 0;
        NActors::TBlockEvents<TEvKqp::TEvCompileResponse> compiler(f.Runtime, [&](auto& ev) {
            return ev->Recipient == f.ServiceActor && ev->Get()->CompileResult->Query
                && ev->Get()->CompileResult->Query->Text() == Query && ++compilations <= 2;
        });
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        for (size_t i = 0; i < 2; ++i) {
            f.Runtime.WaitFor("compile before config change", [&] { return !compiler.empty(); }, TDuration::Seconds(30));
            if (FreshWaiter && i == 1) {
                // A waiter joining the retry has not yet spent its own retry.
                f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
            }
            f.ChangeConfig();
            compiler.Unblock();
        }
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::UNAVAILABLE);
        if (FreshWaiter) {
            f.Receive(false);
        }
        UNIT_ASSERT_VALUES_EQUAL(compilations, FreshWaiter ? 3 : 2);
    }

    static void CheckPrepareAfterReplacement(bool compileCacheV2, bool graph) {
        TPreCboFixture f(compileCacheV2);
        if (graph) {
            f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        }
        auto session = f.Runtime.WaitFuture(f.Kikimr.GetTableClient().CreateSession()).GetSession();
        size_t compilations = 0;
        auto count = f.Runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](const auto& ev) {
            if (ev->Recipient == f.ServiceActor && ev->Get()->CompileResult->Query
                && ev->Get()->CompileResult->Query->Text() == Query) {
                ++compilations;
            }
        });
        NActors::TBlockEvents<TEvKqp::TEvCompileResponse> reply(f.Runtime, [&](const auto& ev) {
            return ev->Sender == f.ServiceActor && ev->Recipient != f.Edge
                && ev->Get()->CompileResult->Query && ev->Get()->CompileResult->Query->Text() == Query;
        });
        auto prepare = session.PrepareDataQuery(Query.c_str());
        f.Runtime.WaitFor("PREPARE reply", [&] { return !reply.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(compilations, 1);
        const auto plan = reply.front()->Get()->CompileResult;
        auto replace = [&](TQueryCacheRevision previous) {
            if (graph) {
                f.Output = std::make_shared<NTest::TFakePreCboGraph>();
            }
            f.SendRecompile(plan->Uid, TString(plan->Query->UserSid()), previous, false,
                std::make_shared<TGUCSettings>(plan->Query->DecodeGUCSettings()), plan->Query->Settings().UsePessimisticLocks);
            TQueryCacheRevision revision;
            const auto replacement = f.Receive(false, &revision);
            UNIT_ASSERT_VALUES_EQUAL(replacement->Uid, plan->Uid);
            UNIT_ASSERT(replacement != plan);
            if (compileCacheV2) {
                UNIT_ASSERT(revision && revision != previous);
            }
            return revision;
        };
        replace(reply.front()->Get()->Reuse.PlanOrigin());
        UNIT_ASSERT_VALUES_EQUAL(compilations, 2);
        reply.Stop().Unblock();
        const auto result = f.Runtime.WaitFuture(prepare);
        AssertSuccessResult(result);
        UNIT_ASSERT_VALUES_EQUAL(result.GetQuery().GetId(), NOperationId::FormatPreparedQueryIdCompat(plan->Uid));
        UNIT_ASSERT_VALUES_EQUAL(compilations, 2);
    }

    Y_UNIT_TEST_TWIN(PrepareDoesNotRetryAfterReplacement, Graph) {
        CheckPrepareAfterReplacement(/*compileCacheV2=*/true, Graph);
    }

    Y_UNIT_TEST(V1PrepareAcceptsReplacedUid) {
        CheckPrepareAfterReplacement(/*compileCacheV2=*/false, /*graph=*/false);
    }

    // A SPLIT occupies the compilation slot of its query like a COMPILE: when it ends, the request queued
    // behind it starts.
    Y_UNIT_TEST(QueueResumesAfterSplit) {
        TPreCboFixture f(true);
        // The CTAS rewrite dereferences the temp tables state of the session.
        auto tempTables = std::make_shared<TKqpTempTablesState>();
        tempTables->Database = "/Root";
        tempTables->TempDirName = "split-session";
        const TString ctas = "CREATE TABLE `/Root/split_target` (PRIMARY KEY (id)) AS SELECT id FROM `/Root/foo`;";
        auto send = [&](bool split) {
            TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", ctas,
                TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY), nullptr, TGUCSettings{});
            f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(f.Token("root@builtin"), "",
                Nothing(), std::move(query), true, false, TInstant::Max(), nullptr, std::make_shared<TGUCSettings>(), Nothing(),
                std::make_shared<std::atomic<bool>>(true), f.Context(), NLWTrace::TOrbit(), tempTables, false, split)));
        };
        send(/*split=*/true);
        send(/*split=*/false);
        UNIT_ASSERT(f.Runtime.GrabEdgeEvent<TEvKqp::TEvSplitResponse>(f.Edge, TDuration::Seconds(30)));
        UNIT_ASSERT(f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge, TDuration::Seconds(30)));
    }

    Y_UNIT_TEST_TWIN(JoinedPrepareSchemaChecks, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        auto client = f.Kikimr.GetTableClient();
        auto active = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        auto first = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        auto second = f.Runtime.WaitFuture(client.CreateSession()).GetSession();

        for (const TString& text : {Query, TString("SELECT 123 AS no_tables;")}) {
            THashSet<TActorId> callers;
            auto requests = f.Runtime.AddObserver<TEvKqp::TEvCompileRequest>([&](const auto& ev) {
                if (ev->Get()->Query && ev->Get()->Query->Text() == text) {
                    callers.insert(ev->Sender);
                }
            });
            auto original = active.PrepareDataQuery(text);
            f.Hold();
            const auto uid = f.Held->Get<TEvKqp::TEvCompileResponse>()->CompileResult->Uid;
            UNIT_ASSERT_VALUES_EQUAL(callers.size(), 1);
            const auto owner = *callers.begin();
            auto a = first.PrepareDataQuery(text);
            auto b = second.PrepareDataQuery(text);
            f.Runtime.WaitFor("two waiting PREPAREs", [&] { return callers.size() == 3; }, TDuration::Seconds(30));

            THashMap<TActorId, size_t> checks;
            auto navigate = f.Runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
                if (callers.contains(ev->Sender)) {
                    ++checks[ev->Sender];
                }
            });
            f.Release();
            AssertSuccessResult(f.Runtime.WaitFuture(original));
            AssertSuccessResult(f.Runtime.WaitFuture(a));
            AssertSuccessResult(f.Runtime.WaitFuture(b));
            for (const auto& caller : callers) {
                const size_t expected = CompileCacheV2 && caller != owner && text == Query ? 1 : 0;
                UNIT_ASSERT_VALUES_EQUAL(checks[caller], expected);
            }
            if (CompileCacheV2) {
                UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 3);
                AssertSuccessResult(f.Runtime.WaitFuture(active.PrepareDataQuery(text)));
                UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 4);
            }
        }
    }

    Y_UNIT_TEST_TWIN(JoinedPrepareChecksDroppedTable, WarmGraph) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto client = f.Kikimr.GetTableClient();
        auto first = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        auto second = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        if (WarmGraph) {
            AssertSuccessResult(f.Runtime.WaitFuture(first.PrepareDataQuery(Query.c_str())));
        }

        auto active = first.PrepareDataQuery(Query.c_str());
        f.Hold();
        AssertSuccessResult(f.Runtime.WaitFuture(second.ExecuteSchemeQuery("DROP TABLE `/Root/foo`;")));
        auto waiting = second.PrepareDataQuery(Query.c_str());
        TDispatchOptions queued;
        queued.FinalEvents.emplace_back(TEvKqp::TEvCompileRequest::EventType);
        f.Runtime.DispatchEvents(queued, TDuration::Seconds(30));
        f.Release();
        AssertSuccessResult(f.Runtime.WaitFuture(active));
        const auto result = f.Runtime.WaitFuture(waiting);
        UNIT_ASSERT_C(!result.IsSuccess(), "PREPARE accepted metadata loaded before DROP TABLE");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "foo");
    }

    Y_UNIT_TEST_TWIN(QueuedPreparePublicationByCacheVersion, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        for (const bool cacheable : {true, false}) {
            const TString text = cacheable ? "SELECT 41 AS queued_prepare;" : "SELECT 42 AS queued_prepare;";
            f.Send("root@builtin", nullptr, text, /*prepare=*/false, /*keepInCache=*/false);
            f.Hold();
            f.Send("root@builtin", nullptr, text, /*prepare=*/true);
            if (cacheable) {
                f.Release();
            } else {
                f.ReleaseUncacheable();
            }

            const auto execution = f.Receive(false);
            const auto prepared = f.Receive(false);
            UNIT_ASSERT_VALUES_EQUAL(execution->AllowCache, cacheable);
            // V2 publishes the shared result for the queued PREPARE: the plan, or only the query of an
            // uncacheable plan.
            UNIT_ASSERT_VALUES_EQUAL(execution->Uid, prepared->Uid);
            f.SendByUid(prepared->Uid);
            if (!CompileCacheV2) {
                UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
            } else if (cacheable) {
                UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, prepared->Uid);
            }
        }
    }

    Y_UNIT_TEST_TWIN(UncacheableRecompileByCacheVersion, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        f.Send();
        TQueryCacheRevision oldRevision, cachedRevision;
        const auto old = f.Receive(false, &oldRevision);
        f.SendRecompile(old->Uid);
        const auto current = f.Receive(false);

        auto uncacheableRecompile = [&](const auto& stale) {
            f.SendRecompile(old->Uid, "root@builtin", stale);
            f.Hold();
            f.ReleaseUncacheable();
            auto result = f.Receive(false);
            UNIT_ASSERT(!result->AllowCache);
            return result;
        };
        const auto first = uncacheableRecompile(oldRevision);
        f.SendByUid(old->Uid);
        const auto cached = f.Receive(true, &cachedRevision);
        UNIT_ASSERT_EQUAL(cached, CompileCacheV2 ? current : first);

        const auto accesses = CompileCacheV2 ? f.Row(old->Uid).GetAccessCount() : 0;
        const auto second = uncacheableRecompile(cachedRevision);
        if (CompileCacheV2) {
            // The query replaces the rejected plan in place: the UID keeps the accesses counted so far.
            UNIT_ASSERT_VALUES_EQUAL(f.Row(old->Uid).GetAccessCount(), accesses);
        }
        f.SendByUid(old->Uid);
        if (CompileCacheV2) {
            // The rejected plan leaves its query under the UID: EXECUTE compiles it again, and a
            // cacheable result takes the UID back as a plan.
            f.Hold();
            f.ReleaseUncacheable();
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, old->Uid);
            f.SendByUid(old->Uid);
            const auto replanned = f.Receive(false);
            UNIT_ASSERT_VALUES_EQUAL(replanned->Uid, old->Uid);
            f.SendByUid(old->Uid);
            UNIT_ASSERT_EQUAL(f.Receive(true), replanned);
        } else {
            UNIT_ASSERT_EQUAL(f.Receive(true), second);
        }

        // Table API returns a reusable ID for keep_in_cache.
        f.Send("root@builtin", nullptr, "SELECT 43;", /*prepare=*/false, /*keepInCache=*/true,
            TInstant::Max(), TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML));
        f.Hold();
        f.ReleaseUncacheable();
        const TString executed = f.Receive(false)->Uid;
        f.SendByUid(executed);
        if (CompileCacheV2) {
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, executed);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        }
    }

    Y_UNIT_TEST(TextOnlyPrepareDoesNotPublishGenericPlan) {
        auto settings = MakeSettings(true, true, 2, {});
        settings.AppConfig.MutableFeatureFlags()->SetEnableFdwTempTableCache(true);
        TPreCboFixture f(settings, /*mockOptimizer=*/false);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        TKqpQuerySettings querySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        querySettings.Syntax = Ydb::Query::Syntax::SYNTAX_YQL_V1;
        const TString sql = BindTables({"/Root/foo"}) + "SELECT id FROM " + BoundTable(0);
        f.Send("root@builtin", nullptr, sql, false, true, TInstant::Max(), querySettings);
        f.Hold();
        UNIT_ASSERT(f.Held->Get<TEvKqp::TEvCompileResponse>()->CapturedGenericPlan);
        // A joined PREPARE needs the UID, but the captured template must stay private.
        f.Send("root@builtin", nullptr, sql, true, true, TInstant::Max(), querySettings);
        f.ReleaseUncacheable();
        const auto uid = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetQueryId(), uid);
        UNIT_ASSERT_VALUES_EQUAL(counters.CompileQueryCacheSize->Val(), 1);
    }

    Y_UNIT_TEST(PrepareTempTableDoesNotRetry) {
        auto settings = MakeSettings(true, true, 100, {});
        settings.SetEnableTempTables(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        TPreCboFixture f(settings);
        auto client = f.Kikimr.GetQueryClient();
        auto session = f.Runtime.WaitFuture(client.GetSession()).GetSession();
        AssertSuccessResult(f.Runtime.WaitFuture(session.ExecuteQuery(
            "CREATE TEMP TABLE Temp (id Int64 NOT NULL, PRIMARY KEY (id));", NYdb::NQuery::TTxControl::NoTx())));

        // Only Query Service can create the temporary table. Exercise PREPARE in
        // the compile service with this session's actual table mapping.
        TKqpTempTablesState::TConstPtr tables;
        auto capture = f.Runtime.AddObserver<TEvKqp::TEvCompileRequest>([&](const auto& ev) {
            if (const auto& state = ev->Get()->TempTablesState; state && !state->TempTables.empty()) {
                tables = state;
            }
        });
        const TString sql = "SELECT id FROM Temp;";
        AssertSuccessResult(f.Runtime.WaitFuture(session.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx())));
        UNIT_ASSERT(tables);
        const auto before = f.Compilations;
        f.Send("root@builtin", tables, sql, /*prepare=*/true);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_VALUES_EQUAL(f.Compilations, before + 1);
    }

    Y_UNIT_TEST(SensitivePrepareDoesNotRetry) {
        TPreCboFixture f(true);
        const TString sql = "CREATE USER user1 PASSWORD 'password1';";
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        f.Hold();
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_VALUES_EQUAL(f.Compilations, 1);
    }

    Y_UNIT_TEST(QueryServiceDdlDoesNotDisplacePreparedQuery) {
        TPreCboFixture f(true, true, /*cacheSize=*/1);
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        const auto prepared = f.Receive(false);
        auto client = f.Kikimr.GetQueryClient();
        for (const TString& ddl : {TString("CREATE TABLE cache_ddl (id Int64, PRIMARY KEY (id));"),
                                   TString("CREATE USER user1 PASSWORD 'password1';")}) {
            AssertSuccessResult(f.Runtime.WaitFuture(client.ExecuteQuery(ddl, NYdb::NQuery::TTxControl::NoTx())));
            const auto rows = NTest::ListQueryCache(f.Runtime, 0, "/Root");
            const auto& entries = rows->Get()->Record.GetCacheCacheQueries();
            UNIT_ASSERT_VALUES_EQUAL(entries.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(entries[0].GetQueryId(), prepared->Uid);
            f.SendByUid(prepared->Uid);
            UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
        }
    }

    Y_UNIT_TEST(UncacheablePrivateRecompileEvictsOnlyRejectedPlan) {
        TPreCboFixture f(true);
        f.Send();
        TQueryCacheRevision planRevision;
        const auto plan = f.Receive(false, &planRevision);
        for (const bool schemaRejected : {false, true}) {
            f.SendRecompile(plan->Uid, "root@builtin", schemaRejected ? planRevision : TQueryCacheRevision{},
                false, std::make_shared<TGUCSettings>(), false, NTest::SomeTempTables());
            f.Hold();
            f.ReleaseUncacheable();
            UNIT_ASSERT(!f.Receive(false)->AllowCache);
            f.SendByUid(plan->Uid);
            if (schemaRejected) {
                // Only the rejected plan goes: the UID keeps its query, which compiles again.
                UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, plan->Uid);
            } else {
                UNIT_ASSERT_EQUAL(f.Receive(true), plan);
            }
        }

        // A PREPARE recompile that rejects the plan answers with the same UID, live even when the
        // result stays uncacheable on every compilation (ydb-platform/ydb#63057).
        f.Send();
        TQueryCacheRevision replacementRevision;
        const auto replacement = f.Receive(true, &replacementRevision);
        UNIT_ASSERT_VALUES_EQUAL(replacement->Uid, plan->Uid);
        f.SendRecompile(replacement->Uid, "root@builtin", replacementRevision, /*prepare=*/true, std::make_shared<TGUCSettings>(),
            false, NTest::SomeTempTables());
        f.Hold();
        f.ReleaseUncacheable();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, replacement->Uid);
        f.SendByUid(replacement->Uid);
        f.Hold();
        f.ReleaseUncacheable();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, replacement->Uid);

        // If that UID goes away during the recompile, the PREPARE compiles its text again under a new UID,
        // which keeps the query even when that result is uncacheable too.
        f.Send();
        TQueryCacheRevision currentRevision;
        const auto current = f.Receive(false, &currentRevision);
        f.SendRecompile(current->Uid, "root@builtin", currentRevision, /*prepare=*/true, std::make_shared<TGUCSettings>(),
            false, NTest::SomeTempTables());
        f.Hold();
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            current->Uid, currentRevision, nullptr)));
        f.ReleaseUncacheable();
        f.Hold();
        f.ReleaseUncacheable();
        const auto retried = f.Receive(false);
        UNIT_ASSERT_VALUES_UNEQUAL(retried->Uid, current->Uid);
        f.SendByUid(retried->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, retried->Uid);
    }

    Y_UNIT_TEST(UncacheablePrepareKeepsSourceSnapshotUid) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString uid = f.Receive(false)->Uid;

        f.Output = nullptr;
        f.Send("root@builtin", nullptr, Query, true);
        f.Hold();
        f.Send("root@builtin", nullptr, Query, true);
        f.ReleaseUncacheable();
        const auto response = f.Receive(false);
        UNIT_ASSERT(!response->AllowCache);
        UNIT_ASSERT_VALUES_EQUAL(response->Uid, uid);
        UNIT_ASSERT_EQUAL(f.Receive(false), response);

        // The optimizer got the graph but did not return it: the plan did not come from the graph, and
        // rejecting the plan leaves the graph in place.
        f.SendByUid(uid);
        f.Hold();
        f.ReleaseUncacheable();
        const auto unused = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            uid, unused->Get()->Reuse.PlanOrigin(), nullptr)));
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetQueryId(), uid);

        // RBO rejects the graph and the result is uncacheable: the UID keeps only the query, which
        // then compiles from text.
        f.RejectInput = true;
        f.SendByUid(uid);
        f.Hold();
        f.ReleaseUncacheable();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        bool fromText = false;
        f.RboHook = [&](const TOptimizerInput& input, TOptimizerCacheOutput&) { fromText = !input.PreCboGraph; };
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT(fromText);
    }

    Y_UNIT_TEST(OnlyPublishedSnapshotCanBeInvalidated) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        auto response = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        const TString uid = response->Get()->CompileResult->Uid;

        auto invalidate = [&](const auto& ev) {
            f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
                ev->CompileResult->Uid, ev->Reuse.PlanOrigin(), nullptr)));
        };

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.SendByUid(uid);
        auto current = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        invalidate(response->Get());
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        invalidate(current->Get());
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(LateFailedCompilationPreservesReplacementGraph) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto first = f.Receive(false);
        f.RboHook = [old = f.Output, &f](const TOptimizerInput& input, TOptimizerCacheOutput& output) {
            if (input.PreCboGraph == old) {
                output.ShouldInvalidateInputGraph = true;
                ythrow yexception() << "test compilation failure using the old graph";
            }
            output.PreCboGraph = f.Output;
        };
        f.SendByUid(first->Uid);
        f.Hold();

        f.SetPgCompatibilityDisabled(!first->Query->DisablePgCompatibility());
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.SendByUid(first->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, first->Uid);
        f.Release();
        UNIT_ASSERT_UNEQUAL(f.ReceiveStatus(), Ydb::StatusIds::SUCCESS);
        f.SendByUid(first->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, first->Uid);
    }

    Y_UNIT_TEST(LateSnapshotCompilePreservesReplacementReplay) {
        auto collected = std::make_shared<TVector<TString>>();
        TPreCboFixture f(true, true, 2, std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected));
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const auto prepared = f.Receive(false);
        f.Replay = "old compilation";
        f.SendByUid(prepared->Uid);
        f.Hold();

        f.SetPgCompatibilityDisabled(!prepared->Query->DisablePgCompatibility());
        f.Output = nullptr;
        f.Replay = "replacement";
        f.SendByUid(prepared->Uid);
        f.Receive(false);
        f.Replay = "old compilation";
        f.Release();
        f.Receive(false);
        UNIT_ASSERT(!collected->empty());
        UNIT_ASSERT_VALUES_EQUAL(collected->back(), "old compilation");
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        f.SendByUid(prepared->Uid);
        f.Receive(true);
        UNIT_ASSERT_VALUES_EQUAL(collected->back(), "replacement");
    }

    Y_UNIT_TEST(EvictedSnapshotPrepareReturnsLiveUid) {
        TPreCboFixture f(true, true, 1);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        const TString old = f.Receive(false)->Uid;
        f.Send("root@builtin", nullptr, Query, true);
        f.Hold();
        f.Send("root@builtin", nullptr, Query, true);
        f.SendRecompile(old, "root@builtin", {}, /*prepare=*/true);
        f.Send("root@builtin", nullptr, "SELECT 43 AS evict_snapshot;");
        f.Receive(false);
        f.Release();
        const TString uid = f.Receive(false)->Uid;
        UNIT_ASSERT_UNEQUAL(uid, old);
        for (size_t i = 0; i < 2; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Row(uid).GetAccessCount(), 2);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
    }

    Y_UNIT_TEST(TextPrepareRetriesOnceAfterGraphEviction) {
        auto collected = std::make_shared<TVector<TString>>();
        TPreCboFixture f(true, true, 1, std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected));
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        auto original = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        const auto oldUid = original->Get()->CompileResult->Uid;
        UNIT_ASSERT(original->Get()->Reuse.PlanOrigin());

        f.Output.reset();
        size_t compilations = 0;
        NActors::TBlockEvents<TEvKqp::TEvCompileResponse> compiler(f.Runtime, [&](const auto& ev) {
            return ev->Recipient == f.ServiceActor && ev->Get()->CompileResult->Query
                && ev->Get()->CompileResult->Query->Text() == Query && ++compilations == 1;
        });
        f.SendRecompile(oldUid, "root@builtin", original->Get()->Reuse.PlanOrigin(), /*prepare=*/true);
        f.Runtime.WaitFor("PREPARE from text", [&] { return !compiler.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(compiler.front()->Get()->CompileResult->Uid, oldUid);
        f.Send("root@builtin", nullptr, "SELECT 43 AS evict_graph;");
        f.Receive(false);
        compiler.Unblock();

        const auto prepared = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(prepared->Uid, oldUid);
        UNIT_ASSERT_VALUES_EQUAL(compilations, 2);
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        f.SendByUid(prepared->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
        // The retry produced its own replay under the published UID.
        NJson::TJsonValue replay;
        UNIT_ASSERT(NJson::ReadJsonTree(collected->back(), &replay));
        UNIT_ASSERT_VALUES_EQUAL(replay["query_id"].GetString(), prepared->Uid);
        UNIT_ASSERT_VALUES_EQUAL(replay["query_text"].GetString(), Query);
        f.SendByUid(oldUid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(OrphanRecompileCannotAbsorbFreshRequest) {
        TPreCboFixture f(true);
        const TString sql = "SELECT 29 AS orphan;";
        TKqpQueryId query(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", sql,
            TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY), nullptr, TGUCSettings{});
        f.SendRecompile("missing", "root@builtin", {}, false, std::make_shared<TGUCSettings>(), false, nullptr, query);
        f.Hold();
        f.Send("root@builtin", nullptr, sql);
        f.Release();

        TQueryCacheRevision origin;
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false, &origin)->Uid, "missing");
        UNIT_ASSERT(!origin);
        const auto fresh = f.Receive(false, &origin);
        UNIT_ASSERT(origin);
        UNIT_ASSERT_UNEQUAL(fresh->Uid, "missing");
        f.SendByUid("missing");
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.Send("root@builtin", nullptr, sql);
        UNIT_ASSERT_EQUAL(f.Receive(true), fresh);
    }

    Y_UNIT_TEST_TWIN(ImplicitTypesSurviveRecompileByUid, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);
        const TString sql = "SELECT $id AS id;";
        auto lookup = [&](auto type) {
            auto types = std::make_shared<TKqpQueryId::TParameterTypes>();
            (*types)["$id"].set_type_id(type);
            TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin", sql,
                TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), types, TGUCSettings{});
            f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileRequest>(
                TPreCboFixture::Token("root@builtin"), "", Nothing(), std::move(query), true, false, TInstant::Max(),
                nullptr, std::make_shared<TGUCSettings>(), Nothing(), std::make_shared<std::atomic<bool>>(true), f.Context())));
        };

        TQueryCacheRevision original;
        lookup(Ydb::Type::INT32);
        const auto first = f.Receive(false, &original);
        lookup(Ydb::Type::UINT32);
        const auto other = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(first->Uid, other->Uid);

        // The request supplies neither text nor types. Only the canonical key knows the signature.
        f.SendRecompile(first->Uid, "root@builtin", original);
        TQueryCacheRevision replaced;
        const auto updated = f.Receive(false, &replaced);
        UNIT_ASSERT_VALUES_EQUAL(bool(original), CompileCacheV2);
        UNIT_ASSERT_VALUES_EQUAL(bool(replaced), CompileCacheV2);
        if (CompileCacheV2) {
            UNIT_ASSERT(original != replaced);
        }
        UNIT_ASSERT_VALUES_EQUAL(updated->Uid, first->Uid);
        UNIT_ASSERT(updated->Query->QueryParameterTypes());
        UNIT_ASSERT(updated->Query->QueryParameterTypes()->at("$id").type_id() == Ydb::Type::INT32);
        lookup(Ydb::Type::INT32);
        UNIT_ASSERT_EQUAL(f.Receive(true), updated);
        lookup(Ydb::Type::UINT32);
        UNIT_ASSERT_EQUAL(f.Receive(true), other);
    }

    Y_UNIT_TEST(V1ParameterizedPrepareKeepsTwoUids) {
        TPreCboFixture f(false);
        const TString sql = "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;";
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        const auto plan = f.Receive(false);
        auto rows = NTest::ListQueryCache(f.Runtime, 0, "/Root");
        THashSet<TString> uids;
        for (const auto& row : rows->Get()->Record.GetCacheCacheQueries()) {
            if (row.GetQuery() == sql) {
                uids.insert(row.GetQueryId());
            }
        }
        UNIT_ASSERT(uids.contains(plan->Uid));
        UNIT_ASSERT_VALUES_EQUAL(uids.size(), 2);
    }

    Y_UNIT_TEST_QUAD(ParameterizedPrepareSharesOneUidAcrossKeys, ChangePgMode, ViaTextOnly) {
        TPreCboFixture f(true, true, /*cacheSize=*/1);
        const TString sql = "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;";
        auto countEntries = [&] {
            auto rows = NTest::ListQueryCache(f.Runtime, 0, "/Root");
            size_t count = 0;
            for (const auto& row : rows->Get()->Record.GetCacheCacheQueries()) {
                count += row.GetQuery() == sql;
            }
            return count;
        };

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        auto response = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        UNIT_ASSERT(response->Get()->Reuse.PlanOrigin());
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(
            response->Get()->CompileResult->Uid, response->Get()->Reuse.PlanOrigin(), nullptr)));
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 0);

        f.Output.reset();
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        TString preparedUid;
        if (ViaTextOnly) {
            f.Hold();
            f.ReleaseUncacheable();
            preparedUid = f.Receive(false)->Uid;
            f.SendByUid(preparedUid);
        }
        TQueryCacheRevision original;
        const auto plan = f.Receive(false, &original);
        if (ViaTextOnly) {
            UNIT_ASSERT_VALUES_EQUAL(plan->Uid, preparedUid);
        }
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 1);

        auto typed = *plan->Query;
        auto types = std::make_shared<TKqpQueryId::TParameterTypes>();
        (*types)["$id"].set_type_id(Ydb::Type::INT64);
        typed.SetQueryParameterTypes(types);
        auto lookup = [&] {
            auto request = NActors::MakeEventUnique<TEvKqp::TEvCompileRequest>(TPreCboFixture::Token("root@builtin"), "", Nothing(),
                TMaybe<TKqpQueryId>(typed), true, false, TInstant::Max(), nullptr, std::make_shared<TGUCSettings>(),
                Nothing(), std::make_shared<std::atomic<bool>>(true), f.Context());
            f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge, request.release()));
        };
        lookup();
        TQueryCacheRevision hit;
        UNIT_ASSERT_EQUAL(f.Receive(true, &hit), plan);
        UNIT_ASSERT(hit == original);

        // Resolve the original typed key even if the new compiler runs in a different PG mode.
        const bool oldMode = typed.DisablePgCompatibility();
        if (ChangePgMode) {
            f.SetPgCompatibilityDisabled(!oldMode);
        }
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.SendRecompile(plan->Uid, "root@builtin", hit, false, std::make_shared<TGUCSettings>(), false, nullptr, typed);
        typed.SetDisablePgCompatibility(ChangePgMode ? !oldMode : oldMode);
        TQueryCacheRevision replaced;
        const auto result = f.Receive(false, &replaced);
        UNIT_ASSERT(result->Query && *result->Query == typed);
        UNIT_ASSERT(replaced && replaced != hit);
        UNIT_ASSERT_VALUES_EQUAL(result->Uid, plan->Uid);
        lookup();
        const auto updated = f.Receive(true, &hit);
        UNIT_ASSERT(hit == replaced);
        UNIT_ASSERT_EQUAL(updated->PreparedQuery, result->PreparedQuery);
        UNIT_ASSERT(!updated->Query->QueryParameterTypes());
        UNIT_ASSERT_VALUES_EQUAL(updated->Query->DisablePgCompatibility(), typed.DisablePgCompatibility());
        f.Output.reset();

        // A delayed rejection of the original revision must neither drop its input
        // types nor overwrite the newer record through either name.
        f.SendRecompile(plan->Uid, "root@builtin", original, false, std::make_shared<TGUCSettings>(), false, nullptr, typed);
        TQueryCacheRevision late;
        const auto stale = f.Receive(false, &late);
        UNIT_ASSERT(stale->Query && *stale->Query == typed);
        UNIT_ASSERT(!late);
        lookup();
        UNIT_ASSERT_EQUAL(f.Receive(true), updated);
        f.Send("root@builtin", nullptr, sql);
        UNIT_ASSERT_EQUAL(f.Receive(true), updated);
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 1);
        if (ChangePgMode) {
            // Moving back by UID must move both keys, leaving neither key under the old mode.
            f.SetPgCompatibilityDisabled(oldMode);
            f.SendByUid(plan->Uid);
            const auto back = f.Receive(false, &hit);
            UNIT_ASSERT_VALUES_EQUAL(back->Uid, plan->Uid);
            UNIT_ASSERT_VALUES_EQUAL(back->Query->DisablePgCompatibility(), oldMode);
            lookup();
            UNIT_ASSERT_EQUAL(f.Receive(true), back);
            f.Send("root@builtin", nullptr, sql);
            UNIT_ASSERT_EQUAL(f.Receive(true), back);
        }
        f.Runtime.Send(IEventHandle::Create(f.ServiceActor, f.Edge,
            NActors::NewEvent<TEvKqp::TEvCompileInvalidateRequest>(updated->Uid, hit, nullptr)));
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 0);
    }

    enum class EUidChange { None, Evict, Replace };

    void CheckChangedSignature(bool viaTypedKey, EUidChange change) {
        TPreCboFixture f(true, true, /*cacheSize=*/1);
        f.Send("root@builtin", nullptr, "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;", /*prepare=*/true);
        TQueryCacheRevision original;
        const auto plan = f.Receive(false, &original);
        auto typed = *plan->Query;
        auto types = std::make_shared<TKqpQueryId::TParameterTypes>();
        (*types)["$id"].set_type_id(Ydb::Type::INT64);
        typed.SetQueryParameterTypes(types);

        // Model a compiler returning a different inferred signature for the same lookup.
        f.Send("root@builtin", nullptr, "DECLARE $id AS String; SELECT id FROM `/Root/foo` WHERE name = $id;",
            /*prepare=*/false, /*keepInCache=*/false);
        const auto other = f.Receive(false);
        f.SendRecompile(plan->Uid, "root@builtin", original, false, std::make_shared<TGUCSettings>(), false, nullptr,
            viaTypedKey ? TMaybe<TKqpQueryId>(typed) : Nothing());
        f.Hold();
        auto& compiled = f.Held->Get<TEvKqp::TEvCompileResponse>()->CompileResult;
        auto changed = TKqpCompileResult::Make(plan->Uid, other->Status, other->Issues, other->MaxReadType,
            other->CompilationDuration, *compiled->Query);
        changed->PreparedQuery = other->PreparedQuery;
        compiled = std::move(changed);
        TKqpCompileResult::TConstPtr replacement;
        if (change == EUidChange::Evict) {
            f.Send("root@builtin", nullptr, "SELECT 43 AS evict_uid;");
            f.Receive(false);
        } else if (change == EUidChange::Replace) {
            // A different queue key can publish a compatible plan for the same UID first.
            f.SendRecompile(plan->Uid, "root@builtin", original, false, std::make_shared<TGUCSettings>(), false, nullptr, typed);
            TQueryCacheRevision newer;
            replacement = f.Receive(false, &newer);
            UNIT_ASSERT(newer && newer != original);
        }
        f.Release();
        auto reply = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->CompileResult->Status,
            viaTypedKey ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT(!reply->Get()->Reuse.Revision);

        // A late incompatible result must never invalidate a newer revision.
        const auto before = f.Compilations;
        f.SendByUid(plan->Uid);
        if (replacement) {
            UNIT_ASSERT_EQUAL(f.Receive(true)->PreparedQuery, replacement->PreparedQuery);
            UNIT_ASSERT_VALUES_EQUAL(f.Compilations, before);
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(f.Compilations, before);

        // The text key can now cache a new plan under a fresh UID.
        const TString sql(plan->Query->Text());
        f.Send("root@builtin", nullptr, sql);
        const auto fresh = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(fresh->Uid, plan->Uid);
        f.Send("root@builtin", nullptr, sql);
        UNIT_ASSERT_EQUAL(f.Receive(true), fresh);
    }

    Y_UNIT_TEST_TWIN(RecompileWithChangedSignatureInvalidatesUid, ViaTypedKey) {
        CheckChangedSignature(ViaTypedKey, EUidChange::None);
    }

    Y_UNIT_TEST_TWIN(RecompileWithChangedSignatureAfterUidRace, Replace) {
        CheckChangedSignature(false, Replace ? EUidChange::Replace : EUidChange::Evict);
    }

    Y_UNIT_TEST_TWIN(ParameterizedPrepareCountsEvictions, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2, true, 1);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        f.Send();
        f.Receive(false);
        const auto before = counters.CompileQueryCacheEvicted->Val();

        // Only V1 inserts a second entry for the typed key.
        const TString sql = "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;";
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(counters.CompileQueryCacheEvicted->Val(), before + (CompileCacheV2 ? 1 : 2));
    }

    Y_UNIT_TEST(PrepareWithAutomaticCacheDisabled) {
        TPreCboFixture f(true, true, 0);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBudgetBytes->Val(), 64_MB);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphEnabled->Val(), 0);
        f.Send("root@builtin", nullptr, Query, true);
        const TString uid = f.Receive(false)->Uid;
        f.Send();
        UNIT_ASSERT_UNEQUAL(f.Receive(false)->Uid, uid);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);

        // An uncacheable PREPARE keeps its query under the UID it returns: EXECUTE compiles it again
        // until a result is cacheable.
        f.Send("root@builtin", nullptr, "SELECT 43;", true);
        f.Hold();
        f.ReleaseUncacheable();
        const TString query = f.Receive(false)->Uid;
        f.SendByUid(query);
        f.Hold();
        f.ReleaseUncacheable();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, query);
        f.SendByUid(query);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, query);
        f.SendByUid(query);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, query);

        // An EXECUTE kept in cache gets no query ID the cache does not keep: a client cache would
        // execute a dead handle.
        auto session = f.Runtime.WaitFuture(f.Kikimr.GetTableClient().CreateSession()).GetSession();
        for (int i = 0; i < 2; ++i) {
            const auto result = f.Runtime.WaitFuture(session.ExecuteDataQuery("SELECT id FROM `/Root/foo` WHERE id = 1;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx(), NYdb::NTable::TExecDataQuerySettings().KeepInQueryCache(true)));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(!result.GetQuery());
        }

        // A PREPARE that lost interest takes no slot for the EXECUTE sharing its compilation: the UID
        // prepared before stays.
        auto interest = f.Send("root@builtin", nullptr, "SELECT 45;", /*prepare=*/true);
        f.Hold();
        f.Send("root@builtin", nullptr, "SELECT 45;");
        interest->store(false);
        f.Release();
        f.Receive(false); // Only the joined EXECUTE is still waiting.
        f.SendByUid(query);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, query);
    }

    Y_UNIT_TEST_TWIN(KeepInCacheAfterClientStopsWaiting, Expired) {
        TPreCboFixture f(true);
        const auto deadline = f.Runtime.GetCurrentTime() + TDuration::Seconds(10);
        auto interest = f.Send("root@builtin", nullptr, Query, /*prepare=*/false, /*keepInCache=*/true, deadline);
        f.Hold();
        if (Expired) {
            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(11));
        } else {
            interest->store(false);
        }
        f.Release();
        const auto plan = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(plan->Uid).GetAccessCount(), 0);
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), plan);
        UNIT_ASSERT_VALUES_EQUAL(f.Row(plan->Uid).GetAccessCount(), 1);
    }

    Y_UNIT_TEST(ExpiredActivePreparePreservesCachedUid) {
        TPreCboFixture f(true, true, 0);
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        const TString original = f.Receive(false)->Uid;
        const auto deadline = f.Runtime.GetCurrentTime() + TDuration::Seconds(10);
        f.Send("root@builtin", nullptr, "SELECT 45;", /*prepare=*/true, /*keepInCache=*/true, deadline);
        f.Hold();
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(11));
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::TIMEOUT);
        f.SendByUid(original);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, original);
    }

    Y_UNIT_TEST(AbandonedQueuedPreparePreservesCachedUid) {
        TPreCboFixture f(true, true, 0);
        f.Send("root@builtin", nullptr, Query, /*prepare=*/true);
        const TString original = f.Receive(false)->Uid;
        for (const bool expired : {false, true}) {
            const TString text = "SELECT 43;";
            f.Send("root@builtin", nullptr, text, /*prepare=*/false, /*keepInCache=*/false);
            f.Hold();
            const auto deadline = expired ? f.Runtime.GetCurrentTime() + TDuration::Seconds(10) : TInstant::Max();
            auto interest = f.Send("root@builtin", nullptr, text, /*prepare=*/true, /*keepInCache=*/true, deadline);
            f.Row(original); // Wait for the service to enqueue PREPARE before abandoning it.
            if (expired) {
                f.Runtime.AdvanceCurrentTime(TDuration::Seconds(11));
            } else {
                interest->store(false);
            }
            f.Release();
            f.Receive(false);
            if (expired) {
                UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::TIMEOUT);
            }
            f.SendByUid(original);
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, original);
        }
    }

    Y_UNIT_TEST(PreparedSnapshotRejectsShadowedTable) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send("root@builtin", nullptr, Query, true);
        const TString uid = f.Receive(false)->Uid;
        auto tables = std::make_shared<TKqpTempTablesState>();
        tables->TempTables["/Root/foo"] = {};
        f.SendByUid(uid, "root@builtin", false, false, TInstant::Max(), {}, tables);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
    }

    Y_UNIT_TEST(DisabledV2CacheIsolatesTempTableRequests) {
        TPreCboFixture f(true, /*readCommitted=*/true, /*cacheSize=*/0);
        f.Send("root@builtin", NTest::SomeTempTables());
        f.Hold();
        f.Send();
        f.Release();
        const TString first = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_UNEQUAL(first, f.Receive(false)->Uid);
        f.Send();
        UNIT_ASSERT_VALUES_UNEQUAL(first, f.Receive(false)->Uid);
    }

    // Waiting requests join a compilation only in the same context: with temp tables the same name can
    // resolve to another table. V1 joins them regardless.
    Y_UNIT_TEST_TWIN(NoJoinAcrossTempTables, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2);

        f.Send("root@builtin", NTest::SomeTempTables(), Query, true);
        f.Hold();
        f.Send("root@builtin", nullptr, Query, true);
        f.Release();
        const TString first = f.Receive(false)->Uid;
        const TString second = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(first == second, !CompileCacheV2);
        for (const auto& uid : {first, second}) {
            f.SendByUid(uid);
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, uid);
        }
    }

}

} // namespace NKikimr::NKqp
