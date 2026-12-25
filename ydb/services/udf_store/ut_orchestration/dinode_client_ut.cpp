#include "snapshot_helpers.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/services/udf_store/compile_controller/compile_controller.h>
#include <ydb/services/udf_store/compile_controller/events.h>
#include <ydb/services/udf_store/events.h>
#include <ydb/services/udf_store/service.h>
#include <ydb/services/udf_store/wasm_artifact_load_actor.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

namespace NKikimr::NUdfStore {

namespace {

constexpr ui64 ControllerTabletId = TTestTxConfig::TxTablet0;
const TDuration SimTimeout = TDuration::Seconds(10);
const TDuration SettleTime = TDuration::Seconds(2);
// Longer than the 10s controller tick, so that one heartbeat is guaranteed.
const TDuration TickTime = TDuration::Seconds(11);

const TString TestCpuSpec = "test-cpu-spec";
const TString TestDatabase = "/dc-1";
const TString ForeignCpuSpec = "some-other-platform";

//! Stands in for the scheme cache. Discovery only reads the domain's processing
//! params out of a navigate, so that is all this has to produce; going through
//! a real scheme cache would drag in a whole schemeshard.
class TFakeSchemeCache: public NActors::TActor<TFakeSchemeCache> {
public:
    explicit TFakeSchemeCache(ui64 controllerTabletId)
        : TActor(&TThis::StateWork)
        , ControllerTabletId(controllerTabletId)
    {
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
            default:
                break;
        }
    }

private:
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
        TAutoPtr<NSchemeCache::TSchemeCacheNavigate> navigate(ev->Get()->Request.Release());
        for (auto& entry : navigate->ResultSet) {
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            // Equal keys mean a non-serverless database, so discovery stops at
            // the first hop instead of asking for the resource domain.
            const TPathId domainKey(TTestTxConfig::SchemeShard, 1);
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(domainKey, domainKey);
            if (ControllerTabletId) {
                entry.DomainInfo->Params.SetWasmCompileController(ControllerTabletId);
            }
        }
        Send(ev->Sender, NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(navigate), 0, ev->Cookie);
    }

    const ui64 ControllerTabletId;
};

struct TEnvOptions {
    //! Zero means the database has no controller yet, i.e. the state an
    //! unmigrated tenant is in.
    ui64 ControllerTabletId = ::NKikimr::NUdfStore::ControllerTabletId;
};

//! The real controller tablet with the real dinode service next to it, and
//! nothing else. Everything the service needs from a database (KQP, metadata
//! provider, scheme cache) is either faked or simply absent, which is enough
//! for the orchestration wire: discovery, pipe, assignment routing, reporting.
class TDinodeEnv {
public:
    explicit TDinodeEnv(const TEnvOptions& options = {})
        : Runtime(1, false)
    {
        Runtime.SetLogPriority(NKikimrServices::METADATA_PROVIDER, NActors::NLog::PRI_DEBUG);

        TAppPrepare app;
        app.AddDomain(TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds("dc-1", /*domainUid=*/0, /*schemeRoot=*/0,
            /*planResolution=*/100500, TVector<ui64>{}, TVector<ui64>{}, TVector<ui64>{}, DefaultPoolKinds(2))
                          .Release());
        SetupChannelProfiles(app);
        SetupTabletServices(Runtime, &app, true);

        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
            Observe(ev);
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateTestBootstrapper(Runtime, CreateTestTabletInfo(::NKikimr::NUdfStore::ControllerTabletId, TTabletTypes::WasmCompileController),
            &CreateWasmCompileController);

        TDispatchOptions bootOptions;
        bootOptions.FinalEvents.emplace_back(TEvTablet::EvBoot);
        Runtime.DispatchEvents(bootOptions, SimTimeout);

        Sender = Runtime.AllocateEdgeActor();

        // Discovery refuses to start without a database name, since it has
        // nothing to navigate to.
        Runtime.GetAppData(0).TenantName = TestDatabase;

        Runtime.RegisterService(MakeSchemeCacheID(), Runtime.Register(new TFakeSchemeCache(options.ControllerTabletId), 0), 0);

        NKikimrConfig::TUdfStoreConfig config;
        config.SetEnabled(true);
        config.SetEnableWasmUdf(true);
        // Object code is host-specific, so the service normally detects the
        // platform; pinning it keeps the assertions independent of the machine.
        config.SetWasmCpuSpecOverride(TestCpuSpec);

        auto functionRegistry = Runtime.GetAppData(0).FunctionRegistry->Clone();
        ServiceId = Runtime.Register(CreateService(config, functionRegistry), 0, Runtime.GetAppData(0).UserPoolId);
        Runtime.RegisterService(MakeServiceId(Runtime.GetNodeId(0)), ServiceId, 0);
        // Tablets get onto this whitelist through their bootstrapper; an actor
        // registered by hand does not, and everything it schedules for itself
        // would be dropped without a word, including the heartbeat tick.
        Runtime.EnableScheduleForActor(ServiceId);
    }

    TTestActorRuntime& GetRuntime() {
        return Runtime;
    }

    ui32 NodeId() const {
        return Runtime.GetNodeId(0);
    }

    //! The service reaches the controller only once its artifact table exists,
    //! and the initializer that reports this runs YQL, which no bare runtime
    //! can serve. Delivering its result directly is the seam that lets the
    //! orchestration code run without a database behind it.
    void InitializeService() {
        SendToService(NActors::NewEvent<TEvArtifactTableInitialized>(
            TStringBuilder() << TestDatabase << "/.metadata/udf_store/artifacts/" << TestCpuSpec));
        Settle();
    }

    void SendToService(NActors::IEventBase* event) {
        Runtime.Send(IEventHandle::Create(ServiceId, Sender, event), 0, true);
    }

    //! Hands the service an assignment the way the controller would, without
    //! having to drive the controller into producing exactly this one.
    void SendAssignment(const TString& name, const TString& uid, ui64 assignmentId, const TString& cpuSpec = TestCpuSpec, bool isLibrary = false,
        TMaybe<ui64> generation = Nothing(), const TString& manifest = "{}")
    {
        auto ev = std::make_unique<TEvCompileController::TEvAssignCompile>();
        auto& record = ev->Record;
        auto& key = *record.MutableKey();
        key.SetName(name);
        key.SetKind(isLibrary ? NKikimrUdfStore::ARTIFACT_KIND_LIBRARY : NKikimrUdfStore::ARTIFACT_KIND_MODULE);
        key.SetUid(uid);
        key.SetCpuSpec(cpuSpec);
        record.SetAssignmentId(assignmentId);
        record.SetManifest(manifest);
        // By default speak for the leader the service actually registered with,
        // so that only the tests about generations have to think about them.
        record.SetControllerGeneration(generation.GetOrElse(SeenGeneration));
        SendToService(ev.release());
        Settle();
    }

    //! Delivers a snapshot the way the metadata provider would, which is what
    //! makes the service decide whether a module needs compiling at all.
    void SendSnapshot(const TVector<TModuleDesc>& modules) {
        SendToService(NActors::NewEvent<NMetadata::NProvider::TEvRefreshSubscriberData>(MakeSnapshot(modules)));
        Settle();
    }

    //! Stands in for the compile actor's local reply. The actor itself cannot
    //! run here: every step of it goes through YQL.
    void ReportCompileResult(const TString& name, bool success, bool deferred = false) {
        SendToService(NActors::NewEvent<TEvWasmCompileResponse>(success, name, success ? TString() : "boom", deferred));
        Settle();
    }

    void SendReady(const TString& name, const TString& uid, bool library = false) {
        auto ready = std::make_unique<TEvCompileController::TEvArtifactReady>();
        auto& key = *ready->Record.MutableKey();
        key.SetName(name);
        key.SetKind(library ? NKikimrUdfStore::ARTIFACT_KIND_LIBRARY : NKikimrUdfStore::ARTIFACT_KIND_MODULE);
        key.SetUid(uid);
        key.SetCpuSpec(TestCpuSpec);
        SendToService(ready.release());
        Settle();
    }

    void FinishLoad(const TString& name) {
        SendToService(new TEvReadBodyResponse(true, name, EUdfType::WASM));
        Settle();
    }

    void Settle(TDuration duration = SettleTime) {
        Runtime.SimulateSleep(duration);
    }

    ui32 ArtifactLoads() const {
        return SeenArtifactLoads;
    }

    ui32 NavigateCount() const {
        return SeenNavigates;
    }

    const TVector<NKikimrUdfStore::TEvRegister>& Registers() const {
        return SeenRegisters;
    }

    //! The generation the real controller announced when the service registered.
    ui64 Generation() const {
        return SeenGeneration;
    }

    const TVector<NKikimrUdfStore::TEvHeartbeat>& Heartbeats() const {
        return SeenHeartbeats;
    }

    const TVector<NKikimrUdfStore::TEvCompileDone>& Done() const {
        return SeenDone;
    }

    const TVector<NKikimrUdfStore::TEvCompileFailed>& Failed() const {
        return SeenFailed;
    }

    const TVector<NKikimrUdfStore::TEvNeedArtifact>& NeedArtifacts() const {
        return SeenNeedArtifacts;
    }

    //! Gaps the node found while the database has no controller to report them
    //! to. Nothing compiles them, so this is the only trace they leave.
    i64 GapsWithoutController() {
        return GetServiceCounters(Runtime.GetAppData(0).Counters, "udf_store")
            ->GetSubgroup("subsystem", "dinode")
            ->GetCounter("WasmGapsWithoutController", false)
            ->Val();
    }

private:
    void Observe(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            case NActors::TEvents::TSystem::Bootstrap:
                if (ev->Sender == ServiceId && dynamic_cast<TWasmArtifactLoadActor*>(Runtime.FindActor(ev->GetRecipientRewrite()))) {
                    ++SeenArtifactLoads;
                }
                break;
            case TEvTxProxySchemeCache::TEvNavigateKeySet::EventType: {
                // The store initializer navigates too, for the metadata tables
                // it creates. Only a lookup of the database itself, which is a
                // single-component path, is the discovery under test.
                const auto* request = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request.Get();
                if (request && request->ResultSet.size() == 1 && request->ResultSet.front().Path.size() == 1)
                {
                    ++SeenNavigates;
                }
                break;
            }
            case TEvCompileController::TEvRegister::EventType:
                SeenRegisters.push_back(ev->Get<TEvCompileController::TEvRegister>()->Record);
                break;
            case TEvCompileController::TEvRegisterResult::EventType:
                SeenGeneration = ev->Get<TEvCompileController::TEvRegisterResult>()->Record.GetControllerGeneration();
                break;
            case TEvCompileController::TEvHeartbeat::EventType:
                SeenHeartbeats.push_back(ev->Get<TEvCompileController::TEvHeartbeat>()->Record);
                break;
            case TEvCompileController::TEvCompileDone::EventType:
                SeenDone.push_back(ev->Get<TEvCompileController::TEvCompileDone>()->Record);
                break;
            case TEvCompileController::TEvCompileFailed::EventType:
                SeenFailed.push_back(ev->Get<TEvCompileController::TEvCompileFailed>()->Record);
                break;
            case TEvCompileController::TEvNeedArtifact::EventType:
                SeenNeedArtifacts.push_back(ev->Get<TEvCompileController::TEvNeedArtifact>()->Record);
                break;
            default:
                break;
        }
    }

    TTestBasicRuntime Runtime;
    TActorId Sender;
    TActorId ServiceId;

    ui32 SeenArtifactLoads = 0;
    ui32 SeenNavigates = 0;
    ui64 SeenGeneration = 0;
    TVector<NKikimrUdfStore::TEvRegister> SeenRegisters;
    TVector<NKikimrUdfStore::TEvHeartbeat> SeenHeartbeats;
    TVector<NKikimrUdfStore::TEvCompileDone> SeenDone;
    TVector<NKikimrUdfStore::TEvCompileFailed> SeenFailed;
    TVector<NKikimrUdfStore::TEvNeedArtifact> SeenNeedArtifacts;
};

}   // namespace

Y_UNIT_TEST_SUITE(WasmCompileControllerClient) {
    Y_UNIT_TEST(DiscoveryRegistersWithController) {
        TDinodeEnv env;
        env.InitializeService();

        UNIT_ASSERT_C(env.NavigateCount() > 0, "discovery never asked the scheme cache");
        UNIT_ASSERT_C(!env.Registers().empty(), "the node never registered with the controller");

        const auto& record = env.Registers().front();
        UNIT_ASSERT_VALUES_EQUAL(record.GetCpuSpec(), TestCpuSpec);
        UNIT_ASSERT_VALUES_EQUAL(record.GetNodeId(), env.NodeId());
    }

    Y_UNIT_TEST(DatabaseWithoutControllerCompilesNothing) {
        // An unmigrated tenant: the params carry no controller id at all. There
        // is no local fallback anymore, so the gap simply stays open.
        TDinodeEnv env({ .ControllerTabletId = 0 });
        env.InitializeService();
        env.Settle(TickTime);

        UNIT_ASSERT_C(env.NavigateCount() > 0, "discovery never asked the scheme cache");
        UNIT_ASSERT_VALUES_EQUAL_C(env.Registers().size(), 0, "the node registered with a controller the database does not have");

        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });
        // Repeating the same gap must not inflate the gauge: every refresh
        // rediscovers it.
        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });

        UNIT_ASSERT_VALUES_EQUAL_C(env.GapsWithoutController(), 1, "a gap nobody can compile was not accounted for");
    }

    Y_UNIT_TEST(SnapshotAsksTheControllerInsteadOfCompiling) {
        TDinodeEnv env;
        env.InitializeService();

        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });

        UNIT_ASSERT_VALUES_EQUAL_C(env.NeedArtifacts().size(), 1, "the node did not report the gap to the controller");
        const auto& key = env.NeedArtifacts().front().GetKey();
        UNIT_ASSERT_VALUES_EQUAL(key.GetName(), "m1");
        UNIT_ASSERT_VALUES_EQUAL(key.GetUid(), "u1");
        UNIT_ASSERT_VALUES_EQUAL(key.GetCpuSpec(), TestCpuSpec);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(key.GetKind()), static_cast<int>(NKikimrUdfStore::ARTIFACT_KIND_MODULE));
    }

    Y_UNIT_TEST(DisabledNativeImportsSkipPreviouslyStoredConsumers) {
        TDinodeEnv env;
        env.InitializeService();
        const TString withHost = R"({
            "module_name":"WithHost","module_type":"module","module_kind":"wasm",
            "required_native_modules":["native_math"],"functions":[{"name":"f","result_type":"Int64"}]})";
        env.SendSnapshot({
            { .Name = "WithHost", .Uid = "u1", .Manifest = withHost },
            { .Name = "Plain", .Uid = "u2" },
        });

        UNIT_ASSERT_VALUES_EQUAL(env.NeedArtifacts().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.NeedArtifacts().front().GetKey().GetName(), "Plain");

        env.SendAssignment("WithHost", "u1", 42, TestCpuSpec, false, Nothing(), withHost);
        env.ReportCompileResult("WithHost", true);
        UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Done().front().GetAssignmentId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 0);

        env.SendAssignment("Plain", "u2", 43, TestCpuSpec, false, Nothing(), MakeManifest("Plain"));
        env.ReportCompileResult("Plain", true);
        UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);
    }

    void CheckWasmReplacement(bool compileFirst) {
        TDinodeEnv env;
        env.InitializeService();
        const auto manifest = MakeManifest("M");
        env.SendSnapshot({ { .Name = "M", .Uid = "u1" } });
        env.SendAssignment("M", "u1", 42, TestCpuSpec, false, Nothing(), manifest);
        env.ReportCompileResult("M", true);
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);

        // The metadata update overtakes the old loader's response.
        env.SendSnapshot({ { .Name = "M", .Uid = "u2" } });
        env.SendAssignment("M", "u2", 43, TestCpuSpec, false, Nothing(), manifest);
        UNIT_ASSERT(env.Failed().empty());

        if (compileFirst) {
            env.ReportCompileResult("M", true);
            UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);
        }
        env.FinishLoad("M");
        if (!compileFirst) {
            env.ReportCompileResult("M", true);
        }
        UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.Done().back().GetAssignmentId(), 43);
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 2);

        env.FinishLoad("M");
        env.SendReady("M", "u2");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 2);
    }

    Y_UNIT_TEST(LateWasmLoadDoesNotHideReplacement) {
        CheckWasmReplacement(false);
    }

    Y_UNIT_TEST(WasmReplacementCompilesWhilePreviousVersionLoads) {
        CheckWasmReplacement(true);
    }

    Y_UNIT_TEST(SupersededQueuedWasmLoadIsSkipped) {
        TDinodeEnv env;
        env.InitializeService();
        const auto manifest = MakeManifest("M");
        for (ui64 id = 1; id <= 3; ++id) {
            const TString uid = TStringBuilder() << "u" << id;
            env.SendSnapshot({ { .Name = "M", .Uid = uid } });
            env.SendAssignment("M", uid, id, TestCpuSpec, false, Nothing(), manifest);
            env.ReportCompileResult("M", true);
        }
        UNIT_ASSERT(env.Failed().empty());
        UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);
        // Once u1 finishes, only u3 is still current.
        env.FinishLoad("M");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 2);
        env.FinishLoad("M");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 2);
    }

    Y_UNIT_TEST(QueuedAndActiveWasmLoadsTrackLibraryVersions) {
        TDinodeEnv env;
        env.InitializeService();
        const auto snapshot = [&](const TString& uid, const TString& libraryUid) {
            env.SendSnapshot({
                { .Name = "L", .Uid = libraryUid, .Type = EUdfType::LIBRARY },
                { .Name = "M", .Uid = uid, .Manifest = MakeManifest("M", { "L" }) },
            });
        };
        snapshot("u1", "v1");
        env.SendReady("L", "v1", true);
        env.SendReady("M", "u1");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);
        snapshot("u2", "v1");
        env.SendReady("M", "u2");
        // The queued u2 still refers to v1 when its dependency changes.
        snapshot("u2", "v2");
        env.FinishLoad("M");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 1);
        env.SendReady("L", "v2", true);
        env.SendReady("M", "u2");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 2);
        // A ready replacement also has to survive a late reply from v2.
        snapshot("u2", "v3");
        env.SendReady("L", "v3", true);
        env.SendReady("M", "u2");
        env.FinishLoad("M");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 3);
        env.FinishLoad("M");
        env.SendReady("M", "u2");
        UNIT_ASSERT_VALUES_EQUAL(env.ArtifactLoads(), 3);
    }

    Y_UNIT_TEST(GapIsReportedOncePerUid) {
        TDinodeEnv env;
        env.InitializeService();

        // Every refresh rediscovers the same gap. Repeating it costs the
        // controller a full rebuild per hint, times every node of the platform.
        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });
        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });
        env.SendSnapshot({ { .Name = "m1", .Uid = "u1" } });

        UNIT_ASSERT_VALUES_EQUAL_C(env.NeedArtifacts().size(), 1, "an unchanged gap was reported again on every snapshot refresh");

        // A re-upload is a different gap and has to reach the controller.
        env.SendSnapshot({ { .Name = "m1", .Uid = "u2" } });

        UNIT_ASSERT_VALUES_EQUAL_C(env.NeedArtifacts().size(), 2, "a re-upload was not reported");
        UNIT_ASSERT_VALUES_EQUAL(env.NeedArtifacts().back().GetKey().GetUid(), "u2");
    }

    Y_UNIT_TEST(AssignmentIsClaimedInHeartbeat) {
        TDinodeEnv env;
        env.InitializeService();
        const size_t beforeAssign = env.Heartbeats().size();
        UNIT_ASSERT_VALUES_EQUAL_C(beforeAssign, 1, "registering did not produce the first heartbeat");

        env.SendAssignment("m1", "u1", /*assignmentId=*/42);
        env.Settle(TickTime);

        UNIT_ASSERT_C(env.Heartbeats().size() > beforeAssign, "no heartbeat after the assignment");
        const auto& record = env.Heartbeats().back();
        UNIT_ASSERT_VALUES_EQUAL_C(record.ActiveAssignmentIdsSize(), 1, "the node did not claim the assignment it was given");
        UNIT_ASSERT_VALUES_EQUAL(record.GetActiveAssignmentIds(0), 42);
    }

    Y_UNIT_TEST(ForeignCpuSpecAssignmentIsRejected) {
        TDinodeEnv env;
        env.InitializeService();

        env.SendAssignment("m1", "u1", /*assignmentId=*/42, ForeignCpuSpec);
        env.Settle(TickTime);

        const auto& record = env.Heartbeats().back();
        UNIT_ASSERT_VALUES_EQUAL_C(record.ActiveAssignmentIdsSize(), 0, "the node accepted an assignment for object code it cannot produce");

        // Silence would leave the platform's slot taken until the assignment
        // expires, which under MaxPerCpuSpec = 1 stalls the whole platform.
        UNIT_ASSERT_VALUES_EQUAL_C(env.Failed().size(), 1, "the refusal was never reported");
        UNIT_ASSERT_VALUES_EQUAL(env.Failed().front().GetAssignmentId(), 42);
        UNIT_ASSERT_C(env.Failed().front().GetStale(), "a refusal was charged to the module's retry budget");
    }

    Y_UNIT_TEST(SecondUidForTheSameNameIsRejected) {
        TDinodeEnv env;
        env.InitializeService();
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);

        // A re-upload while the previous compile is still running. This node
        // cannot take it, and saying nothing would make the controller re-issue
        // it here on every heartbeat for as long as the first compile lasts.
        env.SendAssignment("m1", "u2", /*assignmentId=*/43);
        env.Settle(TickTime);

        UNIT_ASSERT_VALUES_EQUAL_C(env.Failed().size(), 1, "the second assignment was dropped silently");
        UNIT_ASSERT_VALUES_EQUAL(env.Failed().front().GetAssignmentId(), 43);
        UNIT_ASSERT_C(env.Failed().front().GetStale(), "a refusal was counted as a compile failure");

        const auto& record = env.Heartbeats().back();
        UNIT_ASSERT_VALUES_EQUAL_C(record.ActiveAssignmentIdsSize(), 1, "the node claims an assignment it refused");
        UNIT_ASSERT_VALUES_EQUAL(record.GetActiveAssignmentIds(0), 42);
    }

    Y_UNIT_TEST(RepeatedAssignmentIsIdempotent) {
        TDinodeEnv env;
        env.InitializeService();

        // The same right delivered twice, e.g. after a pipe hiccup. Refusing
        // the copy would release a slot this node is legitimately working on.
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);
        env.Settle(TickTime);

        UNIT_ASSERT_VALUES_EQUAL_C(env.Failed().size(), 0, "a re-delivered assignment was refused");
        const auto& record = env.Heartbeats().back();
        UNIT_ASSERT_VALUES_EQUAL(record.ActiveAssignmentIdsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetActiveAssignmentIds(0), 42);
    }

    Y_UNIT_TEST(AssignmentFromAPreviousLeaderIsRejected) {
        TDinodeEnv env;
        env.InitializeService();
        UNIT_ASSERT_C(env.Generation() >= 1, "the controller announced no generation to compare against");

        env.SendAssignment("m1", "u1", /*assignmentId=*/42, TestCpuSpec, /*isLibrary=*/false, env.Generation() - 1);
        env.Settle(TickTime);

        UNIT_ASSERT_VALUES_EQUAL_C(
            env.Heartbeats().back().ActiveAssignmentIdsSize(), 0, "the node took an exclusive right from a leader that no longer holds it");
        UNIT_ASSERT_VALUES_EQUAL_C(env.Failed().size(), 1, "the refusal was never reported");
        UNIT_ASSERT_C(env.Failed().front().GetStale(), "a refusal was charged to the module's retry budget");
    }

    Y_UNIT_TEST(AssignmentFromANewerLeaderIsAccepted) {
        TDinodeEnv env;
        env.InitializeService();

        // A tablet move the node has not been told about yet: the registration
        // reply of the new leader is still in flight, but its assignment is
        // already the current truth.
        env.SendAssignment("m1", "u1", /*assignmentId=*/42, TestCpuSpec, /*isLibrary=*/false, env.Generation() + 1);
        env.Settle(TickTime);

        UNIT_ASSERT_VALUES_EQUAL_C(
            env.Heartbeats().back().ActiveAssignmentIdsSize(), 1, "the node ignored the leader that had actually taken over");
        UNIT_ASSERT_VALUES_EQUAL(env.Heartbeats().back().GetActiveAssignmentIds(0), 42);
    }

    Y_UNIT_TEST(SuccessIsReportedAsDone) {
        TDinodeEnv env;
        env.InitializeService();
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);

        env.ReportCompileResult("m1", /*success=*/true);

        UNIT_ASSERT_VALUES_EQUAL_C(env.Done().size(), 1, "the controller was never told the compile finished");
        UNIT_ASSERT_VALUES_EQUAL(env.Done().front().GetAssignmentId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(env.Done().front().GetKey().GetName(), "m1");
        UNIT_ASSERT_VALUES_EQUAL(env.Done().front().GetKey().GetUid(), "u1");
        UNIT_ASSERT_VALUES_EQUAL(env.Failed().size(), 0);

        // The slot has to be given back, otherwise the node would keep claiming
        // an assignment it has already finished.
        env.Settle(TickTime);
        UNIT_ASSERT_VALUES_EQUAL(env.Heartbeats().back().ActiveAssignmentIdsSize(), 0);
    }

    Y_UNIT_TEST(FailureIsReportedAsFailed) {
        TDinodeEnv env;
        env.InitializeService();
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);

        env.ReportCompileResult("m1", /*success=*/false);

        UNIT_ASSERT_VALUES_EQUAL(env.Failed().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Failed().front().GetAssignmentId(), 42);
        UNIT_ASSERT_C(!env.Failed().front().GetStale(), "a real compile failure was reported as a lost uid race");
        UNIT_ASSERT_VALUES_EQUAL(env.Done().size(), 0);
    }

    Y_UNIT_TEST(DeferredResultIsReportedAsStale) {
        TDinodeEnv env;
        env.InitializeService();
        env.SendAssignment("m1", "u1", /*assignmentId=*/42);

        env.ReportCompileResult("m1", /*success=*/false, /*deferred=*/true);

        UNIT_ASSERT_VALUES_EQUAL(env.Failed().size(), 1);
        UNIT_ASSERT_C(env.Failed().front().GetStale(), "losing to a re-upload was charged to the module's retry budget");
    }
}

}   // namespace NKikimr::NUdfStore
