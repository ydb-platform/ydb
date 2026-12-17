#include <ydb/core/scheme_object_events/events/events.h>
#include <ydb/core/scheme_object_events/external/coro/coro_context.h>
#include <ydb/core/scheme_object_events/external/coro/scheme_cache/actions.h>
#include <ydb/core/scheme_object_events/publisher/build_coro.h>
#include <ydb/core/scheme_object_events/publisher/dispatcher.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

class TCoroTestRuntime final : public NActors::TTestActorRuntimeBase {
public:
    TCoroTestRuntime() {
        SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
        InitNodes();
        AppendToLogSettings(
            NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        IsInitialized = true;
    }
};

class TMockSchemeCacheActor final : public NActors::TActor<TMockSchemeCacheActor> {
public:
    using THandler = std::function<void(
        const NActors::TActorId& sender,
        ui64 cookie,
        NSchemeCache::TSchemeCacheNavigate& request,
        const NActors::TActorContext& ctx)>;

    explicit TMockSchemeCacheActor(THandler handler)
        : TActor(&TMockSchemeCacheActor::StateWork)
        , Handler(std::move(handler))
    {
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, HandleNavigate);
    )

    void HandleNavigate(
        TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        Handler(ev->Sender, ev->Cookie, *ev->Get()->Request, ctx);
    }

    THandler Handler;
};

}

Y_UNIT_TEST_SUITE(SchemeObjectEventsCoroContext) {

Y_UNIT_TEST(ShouldReFetchWithSyncVersionWhenSchemeCacheVersionIsStale) {
    // given
    TCoroTestRuntime runtime;

    ui32 requestCount = 0;
    TVector<bool> observedSyncFlags;
    const NActors::TActorId mockSchemeCache = runtime.Register(new TMockSchemeCacheActor(
        [&](const NActors::TActorId& sender,
            ui64 cookie,
            NSchemeCache::TSchemeCacheNavigate& request,
            const NActors::TActorContext& ctx)
        {
            ++requestCount;
            auto response = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
            auto entry = request.ResultSet.front();
            observedSyncFlags.push_back(entry.SyncVersion);
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.Kind = NSchemeCache::TSchemeCacheNavigate::KindResourcePool;
            entry.Path = {"Root", ".metadata", "workload_manager", "pools", "analytics"};

            auto dirInfo = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TDirEntryInfo>();
            dirInfo->Info.SetSchemeshardId(72075186224037888ULL);
            dirInfo->Info.SetPathId(55);
            dirInfo->Info.MutableVersion()->SetGeneralVersion(requestCount == 1 ? 2 : 5);
            entry.Self = dirInfo;

            auto poolInfo = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TResourcePoolInfo>();
            poolInfo->Kind = NSchemeCache::TSchemeCacheNavigate::KindResourcePool;
            poolInfo->Description.SetName("analytics");
            poolInfo->Description.SetVersion(requestCount == 1 ? 2 : 5);
            (*poolInfo->Description.MutableProperties()->MutableProperties())["concurrent_query_limit"] = "15";
            entry.ResourcePoolInfo = poolInfo;

            response->ResultSet.push_back(std::move(entry));
            ctx.Send(sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(response.Release()), 0, cookie);
        }));
    runtime.RegisterService(MakeSchemeCacheID(), mockSchemeCache);

    const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
    const TSchemeTxCompletion completion{
        .SeqNo = 10,
        .TxId = 500,
        .PlanStep = 250,
        .OperationType = NKikimrSchemeOp::ESchemeOpAlterResourcePool,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 55),
            .Path = "/Root/.metadata/workload_manager/pools/analytics",
            .Version = 5,
        },
        .CreatedAtUs = 123456789ULL,
    };

    const TRetryPolicy retryPolicy{
        .InitialDelay = TDuration::MilliSeconds(10),
        .MaxDelay = TDuration::MilliSeconds(50),
        .MaxAttempts = 3,
        .TotalTimeout = TDuration::Seconds(5),
    };

    // when
    runtime.Register(CreateBuildEventActor(
        replyEdge,
        completion,
        CreateDefaultPublishDispatcher(),
        retryPolicy));
    auto resultEvent = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvBuildEventResult>(replyEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
    UNIT_ASSERT_VALUES_EQUAL(observedSyncFlags.size(), 2u);
    UNIT_ASSERT(!observedSyncFlags[0]);
    UNIT_ASSERT(observedSyncFlags[1]);

    const auto* builtEvent = std::get_if<NKikimrSchemeObjectEvents::TEvent>(&resultEvent->Get()->Result);
    UNIT_ASSERT(builtEvent != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(builtEvent->GetEventId(), 10u);
    UNIT_ASSERT_VALUES_EQUAL(builtEvent->GetCreatedVersion().GetObjectVersion(), 5u);
    UNIT_ASSERT_VALUES_EQUAL(builtEvent->GetResourcePoolAltered().GetName(), "analytics");
}

Y_UNIT_TEST(ShouldRetryOnceWithSyncVersionBeforeReturningNotFound) {
    // given
    TCoroTestRuntime runtime;

    ui32 requestCount = 0;
    TVector<bool> observedSyncFlags;
    const NActors::TActorId mockSchemeCache = runtime.Register(new TMockSchemeCacheActor(
        [&](const NActors::TActorId& sender,
            ui64 cookie,
            NSchemeCache::TSchemeCacheNavigate& request,
            const NActors::TActorContext& ctx)
        {
            ++requestCount;
            auto response = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
            auto entry = request.ResultSet.front();
            observedSyncFlags.push_back(entry.SyncVersion);
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown;
            response->ResultSet.push_back(std::move(entry));
            ctx.Send(sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(response.Release()), 0, cookie);
        }));
    runtime.RegisterService(MakeSchemeCacheID(), mockSchemeCache);

    const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
    const TSchemeTxCompletion completion{
        .SeqNo = 13,
        .TxId = 503,
        .OperationType = NKikimrSchemeOp::ESchemeOpCreateResourcePool,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 58),
            .Path = "/Root/.metadata/workload_manager/pools/dropped",
            .Version = 1,
        },
    };

    // when
    runtime.Register(CreateBuildEventActor(
        replyEdge,
        completion,
        CreateDefaultPublishDispatcher(),
        TRetryPolicy{.MaxAttempts = 3, .TotalTimeout = TDuration::Seconds(5)}));
    auto resultEvent = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvBuildEventResult>(replyEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
    UNIT_ASSERT(!observedSyncFlags[0]);
    UNIT_ASSERT(observedSyncFlags[1]);
    UNIT_ASSERT(std::holds_alternative<TSkip>(resultEvent->Get()->Result));
}

Y_UNIT_TEST(ShouldReturnTimeoutWhenSchemeCacheDoesNotRespond) {
    // given
    TCoroTestRuntime runtime;

    const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
        [](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
        }));
    runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

    const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
    const TSchemeTxCompletion completion{
        .SeqNo = 11,
        .TxId = 501,
        .OperationType = NKikimrSchemeOp::ESchemeOpAlterResourcePool,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 56),
            .Path = "/Root/.metadata/workload_manager/pools/silent",
            .Version = 1,
        },
    };

    const TRetryPolicy retryPolicy{
        .InitialDelay = TDuration::MilliSeconds(5),
        .MaxDelay = TDuration::MilliSeconds(20),
        .MaxAttempts = 2,
        .TotalTimeout = TDuration::MilliSeconds(100),
    };

    // when
    runtime.Register(CreateBuildEventActor(
        replyEdge,
        completion,
        CreateDefaultPublishDispatcher(),
        retryPolicy));
    auto resultEvent = runtime.GrabEdgeEvent<TEvSchemeObjectEvents::TEvBuildEventResult>(replyEdge);

    // then
    UNIT_ASSERT_VALUES_EQUAL(resultEvent->Get()->SeqNo, 11u);
    UNIT_ASSERT(std::holds_alternative<TTimeout>(resultEvent->Get()->Result));
}

Y_UNIT_TEST(ShouldCancelBuildCoroutineCleanlyOnPoisonPill) {
    // given
    TCoroTestRuntime runtime;

    bool requestObserved = false;
    const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
        [&](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
            requestObserved = true;
        }));
    runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

    const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
    const TSchemeTxCompletion completion{
        .SeqNo = 12,
        .TxId = 502,
        .OperationType = NKikimrSchemeOp::ESchemeOpAlterResourcePool,
        .Target = TSchemeTxPath{
            .PathId = TPathId(72075186224037888ULL, 57),
            .Path = "/Root/.metadata/workload_manager/pools/cancelled",
            .Version = 1,
        },
    };

    const NActors::TActorId coroActorId = runtime.Register(CreateBuildEventActor(
        replyEdge,
        completion,
        CreateDefaultPublishDispatcher(),
        TRetryPolicy{.TotalTimeout = TDuration::Seconds(60)}));

    NActors::TDispatchOptions waitForRequest;
    waitForRequest.CustomFinalCondition = [&]() {
        return requestObserved;
    };
    runtime.DispatchEvents(waitForRequest);

    // when
    runtime.Send(coroActorId, replyEdge, new NActors::TEvents::TEvPoisonPill(), 0, true);
    NActors::TDispatchOptions waitForExit;
    waitForExit.CustomFinalCondition = [&]() {
        return runtime.FindActor(coroActorId) == nullptr;
    };
    runtime.DispatchEvents(waitForExit);

    // then
    UNIT_ASSERT(requestObserved);
    UNIT_ASSERT(runtime.FindActor(coroActorId) == nullptr);
    UNIT_ASSERT(runtime.CaptureMailboxEvents(replyEdge.Hint(), replyEdge.NodeId()).empty());
}

}

}
