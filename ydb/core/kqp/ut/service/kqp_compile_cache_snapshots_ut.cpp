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
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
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
        const TString& text = Query, bool prepare = false, bool keepInCache = true, TInstant deadline = TInstant::Max()) {
        auto interest = std::make_shared<std::atomic<bool>>(true);
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", user, text,
            TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY), nullptr, TGUCSettings{});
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

    void SendRecompile(const TString& uid, const TString& user = "root@builtin", TQueryCacheEntryToken stale = {}, bool prepare = false,
        TGUCSettings::TPtr guc = std::make_shared<TGUCSettings>(), bool usePessimisticLocks = false,
        TKqpTempTablesState::TConstPtr tempTables = nullptr) {
        auto request = NActors::MakeEventUnique<TEvKqp::TEvRecompileRequest>(Token(user), "", uid,
            Nothing(), prepare, TInstant::Max(), nullptr, std::move(guc), Nothing(),
            std::make_shared<std::atomic<bool>>(true), Context());
        request->TempTablesState = std::move(tempTables);
        request->StaleEntry = std::move(stale);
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
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *notification->Record.MutableConfig()->MutableTableServiceConfig() = TableServiceConfig;
        Runtime.Send(new IEventHandle(ServiceActor, Edge, notification.Release()));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(Edge, TDuration::Seconds(30)));
    }

    void SetPgCompatibilityDisabled(bool disabled) {
        auto& appData = Runtime.GetAppData();
        NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
        flags.SetDisablePgCompatibility(disabled);
        appData.UpdateRuntimeFlags(flags);
    }

    TKqpCompileResult::TConstPtr Receive(bool fromCache) {
        auto response = Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        auto result = response->Get()->CompileResult;
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, Ydb::StatusIds::SUCCESS, result->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Stats.FromCache, fromCache);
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
        f.Release();
        const auto uid = f.Receive(false)->Uid;
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.WithoutPreCboGraphDuration), coldSamples + 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.WithoutPreCboGraphCpuTimeUs->Val(), coldCpu + coldCpuUs);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphs->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphBytes->Val(), bytes.size());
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
        f.Release();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(false)->Uid, uid);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Attempts", true)->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphStored->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.PreCboGraphDuration), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PreCboGraphCpuTimeUs->Val(), warmCpuUs);
        UNIT_ASSERT_VALUES_EQUAL(samples(counters.WithoutPreCboGraphDuration), coldSamples + 1);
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
        for (auto status : {Ydb::StatusIds::TIMEOUT, Ydb::StatusIds::CANCELLED}) {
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
        }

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
        UNIT_ASSERT_VALUES_EQUAL(counters.GetKqpCounters()->GetCounter("Compilation/PreCboGraph/Resumed", true)->Val(), 0);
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
        const auto rejected = response->Get()->PlanOrigin;
        UNIT_ASSERT(!rejected.expired());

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
        UNIT_ASSERT(rejected.expired());
        f.SendByUid(uid);
        auto fresh = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        UNIT_ASSERT_EQUAL(lastInput, f.Output);
        const auto token = fresh->Get()->PlanOrigin;

        // A failed recompile from text keeps the graph after an interruption or an unavailable node, and
        // evicts it after any other error.
        for (auto status : {Ydb::StatusIds::TIMEOUT, Ydb::StatusIds::CANCELLED, Ydb::StatusIds::UNAVAILABLE, Ydb::StatusIds::SCHEME_ERROR}) {
            f.RboHook = [status](const TOptimizerInput& input, TOptimizerCacheOutput&) {
                if (!input.PreCboGraph) {
                    ythrow NYql::TErrorException(NYql::YqlStatusFromYdbStatus(status)) << "test recompile from text";
                }
            };
            f.SendRecompile(uid, "root@builtin", token);
            UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), status);
        }
        f.SendByUid(uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(FailedRecompileEvictsOnlyRejectedPhysicalPlan) {
        TPreCboFixture f(true);
        f.Send();
        const auto first = f.Receive(false);
        f.SendRecompile(first->Uid, "root@builtin", first);
        const auto replacement = f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(first->Uid, replacement->Uid);
        UNIT_ASSERT(first != replacement);
        // A recompile replaces only the plan it rejected, not a newer one.
        f.SendRecompile(first->Uid, "root@builtin", first);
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
        failRecompile(first);
        UNIT_ASSERT_EQUAL(f.Receive(true), replacement);
        failRecompile(replacement);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // A successful recompile does not bring back a UID erased while it ran.
        f.RboHook = [](const TOptimizerInput&, TOptimizerCacheOutput&) {};
        f.Send();
        const auto current = f.Receive(false);
        f.SendRecompile(current->Uid, "root@builtin", current);
        f.Hold();
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            current->Uid, current, nullptr)));
        f.Release();
        f.Receive(false);
        f.SendByUid(current->Uid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);

        // An expired rejected token proves nothing about the record: the newer plan stays.
        f.Send("root@builtin", nullptr, "SELECT 46 AS expired_token;");
        auto old = f.Receive(false);
        const TString uid = old->Uid;
        f.SendRecompile(uid, "root@builtin", old);
        const auto newer = f.Receive(false);
        const TQueryCacheEntryToken expired = old;
        old.reset();
        UNIT_ASSERT(expired.expired());
        f.SendRecompile(uid, "root@builtin", expired);
        f.Receive(false);
        f.SendByUid(uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), newer);
    }

    Y_UNIT_TEST(PhysicalPlanPrepareRetriesAfterConfigChange) {
        TPreCboFixture f(true);
        f.Send();
        const auto first = f.Receive(false);
        f.SendRecompile(first->Uid, "root@builtin", first, /*prepare=*/true);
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

    Y_UNIT_TEST(RecompileWithDifferentSettingsPreservesPhysicalPlan) {
        TPreCboFixture f(true, /*readCommitted=*/false);
        f.Send();
        const auto prepared = f.Receive(false);

        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto guc = std::make_shared<TGUCSettings>();
        guc->Set("search_path", "custom");
        f.SendRecompile(prepared->Uid, "root@builtin", prepared, false, guc);
        const auto result = f.Receive(false);
        UNIT_ASSERT(result->Query->DecodeGUCSettings() == *guc);
        f.Send();
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);

        f.SendRecompile(prepared->Uid, "root@builtin", prepared, false, guc, /*usePessimisticLocks=*/true);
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
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            uid, privatePlan->Get()->PlanOrigin, nullptr)));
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

        // Publishes a graph for the text; returns the response that carries its UID and token.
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
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            invalidated, published->Get()->PlanOrigin, nullptr)));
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

    // At capacity one: a PREPARE keeps its UID over the typed alias of its query, and an EXECUTE kept in
    // cache returns no query ID that went away during its execution.
    Y_UNIT_TEST(QueryIdsAtCapacityOne) {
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
        f.Send("root@builtin", nullptr, "SELECT 43 AS takes_the_slot;");
        f.Receive(false);
        f.Runtime.Send(held.Release());
        const auto result = f.Runtime.WaitFuture(execution);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(!result.GetQuery());

        // A PREPARE whose UID left the cache before the reply compiles once more: its UID executes.
        holdText = "SELECT id FROM `/Root/foo` WHERE id = 2;";
        auto preparation = session.PrepareDataQuery(holdText);
        f.Runtime.DispatchEvents(captured, TDuration::Seconds(30));
        UNIT_ASSERT(held);
        f.Send("root@builtin", nullptr, "SELECT 47 AS takes_the_slot_again;");
        f.Receive(false);
        f.Runtime.Send(held.Release());
        const auto retried = f.Runtime.WaitFuture(preparation);
        UNIT_ASSERT_C(retried.IsSuccess(), retried.GetIssues().ToString());
        const auto executed = f.Runtime.WaitFuture(retried.GetQuery().Execute(NYdb::NTable::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(executed.IsSuccess(), executed.GetIssues().ToString());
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
            f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileRequest(f.Token("root@builtin"), "",
                Nothing(), std::move(query), true, false, TInstant::Max(), nullptr, std::make_shared<TGUCSettings>(), Nothing(),
                std::make_shared<std::atomic<bool>>(true), f.Context(), NLWTrace::TOrbit(), tempTables, false, split)));
        };
        send(/*split=*/true);
        send(/*split=*/false);
        UNIT_ASSERT(f.Runtime.GrabEdgeEvent<TEvKqp::TEvSplitResponse>(f.Edge, TDuration::Seconds(30)));
        UNIT_ASSERT(f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge, TDuration::Seconds(30)));
    }

    Y_UNIT_TEST(JoinedGraphPrepareChecksDroppedTable) {
        TPreCboFixture f(true);
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        auto client = f.Kikimr.GetTableClient();
        auto first = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        auto second = f.Runtime.WaitFuture(client.CreateSession()).GetSession();
        AssertSuccessResult(f.Runtime.WaitFuture(first.PrepareDataQuery(Query.c_str())));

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
        const auto old = f.Receive(false);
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
        const auto first = uncacheableRecompile(old);
        f.SendByUid(old->Uid);
        const auto cached = f.Receive(true);
        UNIT_ASSERT_EQUAL(cached, CompileCacheV2 ? current : first);

        const auto accesses = CompileCacheV2 ? f.Row(old->Uid).GetAccessCount() : 0;
        const auto second = uncacheableRecompile(cached);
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

        // An EXECUTE kept in cache hands its UID to the client. V2 keeps the query of an uncacheable
        // plan under it; V1 stores nothing.
        f.Send("root@builtin", nullptr, "SELECT 43;");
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

    Y_UNIT_TEST(UncacheablePrivateRecompileEvictsOnlyRejectedPlan) {
        TPreCboFixture f(true);
        f.Send();
        const auto plan = f.Receive(false);
        for (const bool schemaRejected : {false, true}) {
            f.SendRecompile(plan->Uid, "root@builtin", schemaRejected ? TQueryCacheEntryToken(plan) : TQueryCacheEntryToken{},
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
        const auto replacement = f.Receive(true);
        UNIT_ASSERT_VALUES_EQUAL(replacement->Uid, plan->Uid);
        f.SendRecompile(replacement->Uid, "root@builtin", replacement, /*prepare=*/true, std::make_shared<TGUCSettings>(),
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
        const auto current = f.Receive(false);
        f.SendRecompile(current->Uid, "root@builtin", current, /*prepare=*/true, std::make_shared<TGUCSettings>(),
            false, NTest::SomeTempTables());
        f.Hold();
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            current->Uid, current, nullptr)));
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
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            uid, unused->Get()->PlanOrigin, nullptr)));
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
            f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
                ev->CompileResult->Uid, ev->PlanOrigin, nullptr)));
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

    Y_UNIT_TEST(TextPreparePublishesCompiledPlanAfterGraphEviction) {
        auto collected = std::make_shared<TVector<TString>>();
        TPreCboFixture f(true, true, 1, std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected));
        f.Output = std::make_shared<NTest::TFakePreCboGraph>();
        f.Send();
        auto original = f.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(f.Edge);
        const auto oldUid = original->Get()->CompileResult->Uid;
        UNIT_ASSERT(!original->Get()->PlanOrigin.expired());

        f.Output.reset();
        f.SendRecompile(oldUid, "root@builtin", original->Get()->PlanOrigin, /*prepare=*/true);
        f.Hold();
        const auto compiled = f.Held->Get<TEvKqp::TEvCompileResponse>()->CompileResult->PreparedQuery;
        UNIT_ASSERT(compiled);
        // The payload may mention the old UID elsewhere, as a column named after it would.
        auto& message = *f.Held->Get<TEvKqp::TEvCompileResponse>()->ReplayMessage;
        NJson::TJsonValue held;
        UNIT_ASSERT(NJson::ReadJsonTree(message, &held));
        const TString text = held["query_text"].GetString() + " -- " + oldUid;
        held["query_text"] = text;
        message = NJson::WriteJson(held, /*formatOutput=*/false);
        f.Send("root@builtin", nullptr, "SELECT 43 AS evict_graph;");
        f.Receive(false);
        f.Release();

        const auto prepared = f.Receive(false);
        UNIT_ASSERT_UNEQUAL(prepared->Uid, oldUid);
        UNIT_ASSERT_EQUAL(prepared->PreparedQuery, compiled);
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        f.SendByUid(prepared->Uid);
        UNIT_ASSERT_EQUAL(f.Receive(true), prepared);
        // The replay names the published UID, not the one the compile actor serialized (ydb-platform/ydb#63057).
        NJson::TJsonValue replay;
        UNIT_ASSERT(NJson::ReadJsonTree(collected->back(), &replay));
        UNIT_ASSERT_VALUES_EQUAL(replay["query_id"].GetString(), prepared->Uid);
        UNIT_ASSERT_VALUES_EQUAL(replay["query_text"].GetString(), text);
        f.SendByUid(oldUid);
        UNIT_ASSERT_VALUES_EQUAL(f.ReceiveStatus(), Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(ParameterizedPreparePublishesGraphUnderOneKey) {
        TPreCboFixture f(true);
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
        UNIT_ASSERT(!response->Get()->PlanOrigin.expired());
        f.Runtime.Send(new IEventHandle(f.ServiceActor, f.Edge, new TEvKqp::TEvCompileInvalidateRequest(
            response->Get()->CompileResult->Uid, response->Get()->PlanOrigin, nullptr)));
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 0);

        f.Output.reset();
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(countEntries(), 2);
    }

    Y_UNIT_TEST_TWIN(ParameterizedPrepareCountsBothEvictions, CompileCacheV2) {
        TPreCboFixture f(CompileCacheV2, true, 1);
        TKqpCounters counters(f.Runtime.GetAppData().Counters);
        f.Send();
        f.Receive(false);
        const auto before = counters.CompileQueryCacheEvicted->Val();

        // The untyped and typed publications each displace the previous entry in the single slot.
        const TString sql = "DECLARE $id AS Int64; SELECT name FROM `/Root/foo` WHERE id = $id;";
        f.Send("root@builtin", nullptr, sql, /*prepare=*/true);
        f.Receive(false);
        UNIT_ASSERT_VALUES_EQUAL(counters.CompileQueryCacheEvicted->Val(), before + 2);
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
        f.Receive(false);
        f.Receive(false);
        f.SendByUid(query);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(true)->Uid, query);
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
