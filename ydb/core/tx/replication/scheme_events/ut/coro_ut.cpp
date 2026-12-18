#include <ydb/core/tx/replication/scheme_events/coro/coro_context.h>
#include <ydb/core/tx/replication/scheme_events/coro/retry_policy.h>
#include <ydb/core/tx/replication/scheme_events/coro/scheme_cache/actions.h>
#include <ydb/core/tx/replication/scheme_events/coro/schemeshard/actions.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>
#include <utility>

namespace NKikimr::NReplication::NSchemeEvents {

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

constexpr ui32 EvCoroTestResultId = EventSpaceBegin(NActors::TEvents::ES_USERSPACE) + 512;

template <typename TResult>
struct TEvCoroTestResult : public NActors::TEventLocal<TEvCoroTestResult<TResult>, EvCoroTestResultId> {
    TResult Result;

    explicit TEvCoroTestResult(TResult result)
        : Result(std::move(result))
    {
    }
};

template <CCoroAction TAction>
class TAwaitTestActor final : public TCoroActorBase {
public:
    TAwaitTestActor(
        NActors::TActorId replyTo,
        typename TAction::TRequest request,
        TRetryPolicy retryPolicy)
        : TCoroActorBase(retryPolicy)
        , ReplyTo(replyTo)
        , Request(std::move(request))
    {
    }

protected:
    void ExecuteCoro(TCoroContext& context) override {
        auto result = context.Await<TAction>(Request);
        SendActorEvent(
            ReplyTo,
            MakeHolder<TEvCoroTestResult<typename TAction::TResult>>(std::move(result)));
    }

private:
    NActors::TActorId ReplyTo;
    typename TAction::TRequest Request;
};

template <CCoroAction TAction>
NActors::IActor* CreateAwaitTestActor(
    NActors::TActorId replyTo,
    typename TAction::TRequest request,
    TRetryPolicy retryPolicy)
{
    return new NActors::TActorCoro(
        MakeHolder<TAwaitTestActor<TAction>>(replyTo, std::move(request), retryPolicy));
}

}

Y_UNIT_TEST_SUITE(SchemeEventsProtoTest) {
    Y_UNIT_TEST(ShouldRoundTripResyncMarkers) {
        // given
        NKikimrReplicationSchemeEvents::TEvent started;
        started.SetEventId(42);
        started.MutableEntity()->SetKind(NKikimrReplicationSchemeEvents::ENTITY_KIND_DATABASE);
        started.MutableEntity()->SetPath("/Root");
        started.SetCreatedTsUs(123456);
        started.MutableCreatedVersion()->SetTxId(10);
        started.MutableResyncStarted()->SetResyncId(900);

        NKikimrReplicationSchemeEvents::TEvent finished;
        finished.SetEventId(43);
        finished.MutableResyncFinished()->SetResyncId(900);

        // when
        TString serializedStarted;
        TString serializedFinished;
        UNIT_ASSERT(started.SerializeToString(&serializedStarted));
        UNIT_ASSERT(finished.SerializeToString(&serializedFinished));

        NKikimrReplicationSchemeEvents::TEvent parsedStarted;
        NKikimrReplicationSchemeEvents::TEvent parsedFinished;
        UNIT_ASSERT(parsedStarted.ParseFromString(serializedStarted));
        UNIT_ASSERT(parsedFinished.ParseFromString(serializedFinished));

        // then
        UNIT_ASSERT_VALUES_EQUAL(parsedStarted.GetEventId(), 42u);
        UNIT_ASSERT_VALUES_EQUAL(parsedStarted.GetEntity().GetPath(), "/Root");
        UNIT_ASSERT(parsedStarted.HasResyncStarted());
        UNIT_ASSERT_VALUES_EQUAL(parsedStarted.GetResyncStarted().GetResyncId(), 900u);
        UNIT_ASSERT(parsedFinished.HasResyncFinished());
        UNIT_ASSERT_VALUES_EQUAL(parsedFinished.GetResyncFinished().GetResyncId(), 900u);
    }
}

Y_UNIT_TEST_SUITE(SchemeEventsRetryPolicyTest) {
    Y_UNIT_TEST(ShouldClampExponentialBackoffAndRespectMaxAttempts) {
        // given
        const TRetryPolicy policy{
            .InitialDelay = TDuration::MilliSeconds(100),
            .MaxDelay = TDuration::MilliSeconds(350),
            .BackoffMultiplier = 2.0,
            .MaxAttempts = 3,
            .UseJitter = false,
        };

        // when
        const TDuration firstDelay = policy.ComputeDelay(1);
        const TDuration secondDelay = policy.ComputeDelay(2);
        const TDuration thirdDelay = policy.ComputeDelay(3);

        // then
        UNIT_ASSERT_VALUES_EQUAL(firstDelay, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(secondDelay, TDuration::MilliSeconds(200));
        UNIT_ASSERT_VALUES_EQUAL(thirdDelay, TDuration::MilliSeconds(350));
        UNIT_ASSERT(policy.HasNextAttempt(0));
        UNIT_ASSERT(policy.HasNextAttempt(2));
        UNIT_ASSERT(!policy.HasNextAttempt(3));
    }

    Y_UNIT_TEST(ShouldBoundJitteredDelayWithinCap) {
        // given
        const TRetryPolicy policy{
            .InitialDelay = TDuration::MilliSeconds(100),
            .MaxDelay = TDuration::MilliSeconds(250),
            .BackoffMultiplier = 2.0,
            .UseJitter = true,
        };

        // when
        TVector<TDuration> firstDelays;
        TVector<TDuration> fourthDelays;
        for (ui32 sample = 0; sample < 32; ++sample) {
            firstDelays.push_back(policy.ComputeDelay(1));
            fourthDelays.push_back(policy.ComputeDelay(4));
        }

        // then
        for (const TDuration delay : firstDelays) {
            UNIT_ASSERT_LE(delay, TDuration::MilliSeconds(100));
        }
        for (const TDuration delay : fourthDelays) {
            UNIT_ASSERT_LE(delay, TDuration::MilliSeconds(250));
        }
    }
}

Y_UNIT_TEST_SUITE(SchemeEventsCoroTest) {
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
                entry.ResourcePoolInfo = poolInfo;

                response->ResultSet.push_back(std::move(entry));
                ctx.Send(sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(response.Release()), 0, cookie);
            }));
        runtime.RegisterService(MakeSchemeCacheID(), mockSchemeCache);

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NCoro::TSchemeCache::TDescribePath::TRequest request{
            .PathId = TPathId(72075186224037888ULL, 55),
            .Path = "/Root/.metadata/workload_manager/pools/analytics",
            .MinVersion = 5,
        };
        const TRetryPolicy retryPolicy{
            .InitialDelay = TDuration::MilliSeconds(10),
            .MaxDelay = TDuration::MilliSeconds(50),
            .MaxAttempts = 3,
            .TotalTimeout = TDuration::Seconds(5),
            .UseJitter = false,
        };

        // when
        runtime.Register(CreateAwaitTestActor<NCoro::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<TEvCoroTestResult<NCoro::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
        UNIT_ASSERT_VALUES_EQUAL(observedSyncFlags.size(), 2u);
        UNIT_ASSERT(!observedSyncFlags[0]);
        UNIT_ASSERT(observedSyncFlags[1]);

        const auto* described = std::get_if<NCoro::TSchemeCache::TDescribePath::TResponse>(&reply->Get()->Result);
        UNIT_ASSERT(described != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(described->GeneralVersion, 5u);
        UNIT_ASSERT(described->Entry.ResourcePoolInfo);
        UNIT_ASSERT_VALUES_EQUAL(described->Entry.ResourcePoolInfo->Description.GetName(), "analytics");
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
        const NCoro::TSchemeCache::TDescribePath::TRequest request{
            .Path = "/Root/missing",
        };

        // when
        runtime.Register(CreateAwaitTestActor<NCoro::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            TRetryPolicy{.MaxAttempts = 3, .TotalTimeout = TDuration::Seconds(5), .UseJitter = false}));
        auto reply = runtime.GrabEdgeEvent<TEvCoroTestResult<NCoro::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
        UNIT_ASSERT(!observedSyncFlags[0]);
        UNIT_ASSERT(observedSyncFlags[1]);
        UNIT_ASSERT(std::holds_alternative<TNotFound>(reply->Get()->Result));
    }

    Y_UNIT_TEST(ShouldReturnTimeoutWhenSchemeCacheDoesNotRespond) {
        // given
        TCoroTestRuntime runtime;
        const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
            [](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
            }));
        runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NCoro::TSchemeCache::TDescribePath::TRequest request{
            .Path = "/Root/silent",
        };
        const TRetryPolicy retryPolicy{
            .InitialDelay = TDuration::MilliSeconds(5),
            .MaxDelay = TDuration::MilliSeconds(20),
            .MaxAttempts = 2,
            .TotalTimeout = TDuration::MilliSeconds(100),
            .UseJitter = false,
        };

        // when
        runtime.Register(CreateAwaitTestActor<NCoro::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<TEvCoroTestResult<NCoro::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT(std::holds_alternative<TTimeout>(reply->Get()->Result));
    }

    Y_UNIT_TEST(ShouldCancelCoroutineCleanlyOnPoisonPill) {
        // given
        TCoroTestRuntime runtime;
        bool requestObserved = false;
        const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
            [&](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
                requestObserved = true;
            }));
        runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NActors::TActorId coroActorId = runtime.Register(
            CreateAwaitTestActor<NCoro::TSchemeCache::TDescribePath>(
                replyEdge,
                NCoro::TSchemeCache::TDescribePath::TRequest{.Path = "/Root/cancelled"},
                TRetryPolicy{.TotalTimeout = TDuration::Seconds(60), .UseJitter = false}));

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

    Y_UNIT_TEST(ShouldRejectInvalidSchemeShardRequestsWithoutNetworkCalls) {
        // given
        TCoroTestRuntime runtime;
        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{.MaxAttempts = 1, .TotalTimeout = TDuration::Seconds(5), .UseJitter = false};

        // when
        runtime.Register(CreateAwaitTestActor<NCoro::TSchemeShard::TDescribeScheme>(
            replyEdge,
            NCoro::TSchemeShard::TDescribeScheme::TRequest{.TabletId = 1, .Path = ""},
            retryPolicy));
        auto describeReply = runtime.GrabEdgeEvent<
            TEvCoroTestResult<NCoro::TSchemeShard::TDescribeScheme::TResult>>(replyEdge);

        runtime.Register(CreateAwaitTestActor<NCoro::TSchemeShard::TDescribeLogin>(
            replyEdge,
            NCoro::TSchemeShard::TDescribeLogin::TRequest{.TabletId = 0},
            retryPolicy));
        auto loginReply = runtime.GrabEdgeEvent<
            TEvCoroTestResult<NCoro::TSchemeShard::TDescribeLogin::TResult>>(replyEdge);

        // then
        const auto* describeError = std::get_if<TError>(&describeReply->Get()->Result);
        UNIT_ASSERT(describeError != nullptr);
        UNIT_ASSERT(!describeError->Retriable);

        const auto* loginError = std::get_if<TError>(&loginReply->Get()->Result);
        UNIT_ASSERT(loginError != nullptr);
        UNIT_ASSERT(!loginError->Retriable);
    }
}

}
