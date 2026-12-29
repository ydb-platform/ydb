#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/tx/replication/scheme_events/async/async_context.h>
#include <ydb/core/tx/replication/scheme_events/async/retry_policy.h>
#include <ydb/core/tx/replication/scheme_events/async/scheme_cache/actions.h>
#include <ydb/core/tx/replication/scheme_events/async/schemeshard/actions.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <ydb/library/actors/async/task_group.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/scope.h>

#include <functional>
#include <utility>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

class TAsyncTestRuntime final : public NActors::TTestActorRuntimeBase {
public:
    TAsyncTestRuntime() {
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

class TMockTabletResolverActor final : public NActors::TActor<TMockTabletResolverActor> {
public:
    explicit TMockTabletResolverActor(THashMap<ui64, NActors::TActorId> tabletIdToActor)
        : TActor(&TMockTabletResolverActor::StateWork)
        , TabletIdToActor(std::move(tabletIdToActor))
    {
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(TEvTabletResolver::TEvForward, HandleForward);
        IgnoreFunc(TEvTabletResolver::TEvTabletProblem);
    )

    void HandleForward(TEvTabletResolver::TEvForward::TPtr& ev, const NActors::TActorContext& ctx) {
        const ui64 tabletId = ev->Get()->TabletID;
        const auto found = TabletIdToActor.find(tabletId);
        if (found == TabletIdToActor.end()) {
            ctx.Send(ev->Sender, new TEvTabletResolver::TEvForwardResult(NKikimrProto::ERROR, tabletId), 0, ev->Cookie);
            return;
        }
        ctx.Send(
            ev->Sender,
            new TEvTabletResolver::TEvForwardResult(tabletId, found->second, found->second, 1),
            0,
            ev->Cookie);
    }

    THashMap<ui64, NActors::TActorId> TabletIdToActor;
};

class TMockSchemeShardActor final : public NActors::TActor<TMockSchemeShardActor> {
public:
    using TDescribeHandler = std::function<void(
        const NActors::TActorId& sender,
        const NActors::TActorId& pipeServerId,
        ui64 cookie,
        const NKikimrSchemeOp::TDescribePath& request,
        const NActors::TActorContext& ctx)>;

    using TListUsersHandler = std::function<void(
        const NActors::TActorId& sender,
        const NActors::TActorId& pipeServerId,
        ui64 cookie,
        const NKikimrScheme::TEvListUsers& request,
        const NActors::TActorContext& ctx)>;

    explicit TMockSchemeShardActor(TDescribeHandler describeHandler, TListUsersHandler listUsersHandler = {})
        : TActor(&TMockSchemeShardActor::StateWork)
        , DescribeHandler(std::move(describeHandler))
        , ListUsersHandler(std::move(listUsersHandler))
    {
    }

private:
    STRICT_STFUNC(StateWork,
        HFunc(TEvTabletPipe::TEvConnect, HandleConnect);
        HFunc(NSchemeShard::TEvSchemeShard::TEvDescribeScheme, HandleDescribeScheme);
        HFunc(NSchemeShard::TEvSchemeShard::TEvListUsers, HandleListUsers);
        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDestroyed);
    )

    void HandleConnect(TEvTabletPipe::TEvConnect::TPtr& ev, const NActors::TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        const NActors::TActorId clientId = ActorIdFromProto(record.GetClientId());
        const NActors::TActorId serverId = ctx.Register(NTabletPipe::CreateServer(
            record.GetTabletId(),
            clientId,
            ev->InterconnectSession,
            record.GetFeatures(),
            ev->Cookie));
        NTabletPipe::ActivateServer(
            record.GetTabletId(),
            serverId,
            NActors::TActorIdentity(ctx.SelfID),
            ctx.SelfID,
            true,
            1,
            {});
    }

    void HandleDescribeScheme(
        NSchemeShard::TEvSchemeShard::TEvDescribeScheme::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        if (DescribeHandler) {
            DescribeHandler(ev->Sender, ev->Recipient, ev->Cookie, ev->Get()->Record, ctx);
        }
    }

    void HandleListUsers(
        NSchemeShard::TEvSchemeShard::TEvListUsers::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        if (ListUsersHandler) {
            ListUsersHandler(ev->Sender, ev->Recipient, ev->Cookie, ev->Get()->Record, ctx);
        }
    }

    TDescribeHandler DescribeHandler;
    TListUsersHandler ListUsersHandler;
};

constexpr ui32 EvAsyncTestResultId = EventSpaceBegin(NActors::TEvents::ES_USERSPACE) + 512;

template <typename TResult>
struct TEvAsyncTestResult : public NActors::TEventLocal<TEvAsyncTestResult<TResult>, EvAsyncTestResultId> {
    TResult Result;

    explicit TEvAsyncTestResult(TResult result)
        : Result(std::move(result))
    {
    }
};

template <CAsyncAction TAction>
class TCallTestActor final : public NActors::TActorBootstrapped<TCallTestActor<TAction>> {
public:
    TCallTestActor(
        NActors::TActorId replyTo,
        typename TAction::TRequest request,
        TRetryPolicy retryPolicy,
        bool* unwoundFlag = nullptr)
        : ReplyTo(replyTo)
        , Request(std::move(request))
        , Context(retryPolicy)
        , UnwoundFlag(unwoundFlag)
    {
    }

    void Bootstrap() {
        this->Become(&TCallTestActor::StateWork);
        ExecuteCall();
    }

private:
    STRICT_STFUNC(StateWork,
        sFunc(NActors::TEvents::TEvPoison, HandlePoison);
    )

    void HandlePoison() {
        this->PassAway();
    }

    void ExecuteCall() {
        Y_DEFER {
            if (UnwoundFlag) {
                *UnwoundFlag = true;
            }
        };
        auto result = co_await Context.Call<TAction>(std::move(Request));
        this->Send(ReplyTo, new TEvAsyncTestResult<typename TAction::TResult>(std::move(result)));
        this->PassAway();
    }

    NActors::TActorId ReplyTo;
    typename TAction::TRequest Request;
    TAsyncContext Context;
    bool* UnwoundFlag = nullptr;
};

struct TConcurrentPipeResults {
    NAsync::TSchemeShard::TDescribeScheme::TResult First;
    NAsync::TSchemeShard::TDescribeScheme::TResult Second;
};

class TConcurrentPipesTestActor final : public NActors::TActorBootstrapped<TConcurrentPipesTestActor> {
public:
    TConcurrentPipesTestActor(
        NActors::TActorId replyTo,
        NAsync::TSchemeShard::TDescribeScheme::TRequest firstRequest,
        NAsync::TSchemeShard::TDescribeScheme::TRequest secondRequest,
        TRetryPolicy retryPolicy)
        : ReplyTo(replyTo)
        , FirstRequest(std::move(firstRequest))
        , SecondRequest(std::move(secondRequest))
        , Context(retryPolicy)
    {
    }

    void Bootstrap() {
        Become(&TConcurrentPipesTestActor::StateWork);
        ExecuteBothCalls();
    }

private:
    STRICT_STFUNC(StateWork,
        sFunc(NActors::TEvents::TEvPoison, HandlePoison);
    )

    void HandlePoison() {
        PassAway();
    }

    void ExecuteBothCalls() {
        using TDescribe = NAsync::TSchemeShard::TDescribeScheme;
        TConcurrentPipeResults results = co_await NActors::WithTaskGroup<TDescribe::TResult>(
            [this](NActors::TTaskGroup<TDescribe::TResult>& group) -> NActors::async<TConcurrentPipeResults> {
                const size_t firstIdx = group.Add([this]() -> NActors::async<TDescribe::TResult> {
                    co_return co_await Context.Call<TDescribe>(FirstRequest);
                });
                group.Add([this]() -> NActors::async<TDescribe::TResult> {
                    co_return co_await Context.Call<TDescribe>(SecondRequest);
                });

                TConcurrentPipeResults collected;
                while (group) {
                    auto next = co_await group.NextResult();
                    if (next.GetIndex() == firstIdx) {
                        collected.First = next.ExtractValue();
                    } else {
                        collected.Second = next.ExtractValue();
                    }
                }
                co_return collected;
            });

        Send(ReplyTo, new TEvAsyncTestResult<TConcurrentPipeResults>(std::move(results)));
        PassAway();
    }

    NActors::TActorId ReplyTo;
    NAsync::TSchemeShard::TDescribeScheme::TRequest FirstRequest;
    NAsync::TSchemeShard::TDescribeScheme::TRequest SecondRequest;
    TAsyncContext Context;
};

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

    Y_UNIT_TEST(ShouldHandleMaxDelayWithJitterWithoutOverflow) {
        // given
        const TRetryPolicy policy{
            .InitialDelay = TDuration::Max(),
            .MaxDelay = TDuration::Max(),
            .BackoffMultiplier = 2.0,
            .UseJitter = true,
        };

        // when
        const TDuration delay = policy.ComputeDelay(1);

        // then
        UNIT_ASSERT_LE(delay, TDuration::Max());
    }
}

Y_UNIT_TEST_SUITE(SchemeEventsAsyncTest) {
    Y_UNIT_TEST(ShouldReFetchWithSyncVersionWhenSchemeCacheVersionIsStale) {
        // given
        TAsyncTestRuntime runtime;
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
        const NAsync::TSchemeCache::TDescribePath::TRequest request{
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
        runtime.Register(new TCallTestActor<NAsync::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<TEvAsyncTestResult<NAsync::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
        UNIT_ASSERT_VALUES_EQUAL(observedSyncFlags.size(), 2u);
        UNIT_ASSERT(!observedSyncFlags[0]);
        UNIT_ASSERT(observedSyncFlags[1]);

        const auto* described = std::get_if<NAsync::TSchemeCache::TDescribePath::TResponse>(&reply->Get()->Result);
        UNIT_ASSERT(described != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(described->GeneralVersion, 5u);
        UNIT_ASSERT(described->Entry.ResourcePoolInfo);
        UNIT_ASSERT_VALUES_EQUAL(described->Entry.ResourcePoolInfo->Description.GetName(), "analytics");
    }

    Y_UNIT_TEST(ShouldRetryOnceWithSyncVersionBeforeReturningNotFound) {
        // given
        TAsyncTestRuntime runtime;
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
        const NAsync::TSchemeCache::TDescribePath::TRequest request{
            .Path = "/Root/missing",
        };

        // when
        runtime.Register(new TCallTestActor<NAsync::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            TRetryPolicy{.MaxAttempts = 3, .TotalTimeout = TDuration::Seconds(5), .UseJitter = false}));
        auto reply = runtime.GrabEdgeEvent<TEvAsyncTestResult<NAsync::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(requestCount, 2u);
        UNIT_ASSERT(!observedSyncFlags[0]);
        UNIT_ASSERT(observedSyncFlags[1]);
        UNIT_ASSERT(std::holds_alternative<TNotFound>(reply->Get()->Result));
    }

    Y_UNIT_TEST(ShouldReturnTimeoutWhenSchemeCacheDoesNotRespond) {
        // given
        TAsyncTestRuntime runtime;
        const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
            [](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
            }));
        runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NAsync::TSchemeCache::TDescribePath::TRequest request{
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
        runtime.Register(new TCallTestActor<NAsync::TSchemeCache::TDescribePath>(
            replyEdge,
            request,
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<TEvAsyncTestResult<NAsync::TSchemeCache::TDescribePath::TResult>>(replyEdge);

        // then
        UNIT_ASSERT(std::holds_alternative<TTimeout>(reply->Get()->Result));
    }

    Y_UNIT_TEST(ShouldCancelInFlightCallCleanlyOnPoisonPill) {
        // given
        TAsyncTestRuntime runtime;
        bool requestObserved = false;
        bool unwound = false;
        const NActors::TActorId silentSchemeCache = runtime.Register(new TMockSchemeCacheActor(
            [&](const NActors::TActorId&, ui64, NSchemeCache::TSchemeCacheNavigate&, const NActors::TActorContext&) {
                requestObserved = true;
            }));
        runtime.RegisterService(MakeSchemeCacheID(), silentSchemeCache);

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NActors::TActorId actorId = runtime.Register(
            new TCallTestActor<NAsync::TSchemeCache::TDescribePath>(
                replyEdge,
                NAsync::TSchemeCache::TDescribePath::TRequest{.Path = "/Root/cancelled"},
                TRetryPolicy{.TotalTimeout = TDuration::Seconds(60), .UseJitter = false},
                &unwound));

        NActors::TDispatchOptions waitForRequest;
        waitForRequest.CustomFinalCondition = [&]() {
            return requestObserved;
        };
        runtime.DispatchEvents(waitForRequest);

        // when
        runtime.Send(actorId, replyEdge, new NActors::TEvents::TEvPoisonPill(), 0, true);
        NActors::TDispatchOptions waitForExit;
        waitForExit.CustomFinalCondition = [&]() {
            return runtime.FindActor(actorId) == nullptr;
        };
        runtime.DispatchEvents(waitForExit);

        // then
        UNIT_ASSERT(requestObserved);
        UNIT_ASSERT(unwound);
        UNIT_ASSERT(runtime.FindActor(actorId) == nullptr);
        UNIT_ASSERT(runtime.CaptureMailboxEvents(replyEdge.Hint(), replyEdge.NodeId()).empty());
    }

    Y_UNIT_TEST(ShouldRejectInvalidSchemeShardRequestsWithoutNetworkCalls) {
        // given
        TAsyncTestRuntime runtime;
        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{.MaxAttempts = 1, .TotalTimeout = TDuration::Seconds(5), .UseJitter = false};

        // when
        runtime.Register(new TCallTestActor<NAsync::TSchemeShard::TDescribeScheme>(
            replyEdge,
            NAsync::TSchemeShard::TDescribeScheme::TRequest{.TabletId = 1, .Path = ""},
            retryPolicy));
        auto describeReply = runtime.GrabEdgeEvent<
            TEvAsyncTestResult<NAsync::TSchemeShard::TDescribeScheme::TResult>>(replyEdge);

        runtime.Register(new TCallTestActor<NAsync::TSchemeShard::TDescribeLogin>(
            replyEdge,
            NAsync::TSchemeShard::TDescribeLogin::TRequest{.TabletId = 0},
            retryPolicy));
        auto loginReply = runtime.GrabEdgeEvent<
            TEvAsyncTestResult<NAsync::TSchemeShard::TDescribeLogin::TResult>>(replyEdge);

        // then
        const auto* describeError = std::get_if<TError>(&describeReply->Get()->Result);
        UNIT_ASSERT(describeError != nullptr);
        UNIT_ASSERT(!describeError->Retriable);

        const auto* loginError = std::get_if<TError>(&loginReply->Get()->Result);
        UNIT_ASSERT(loginError != nullptr);
        UNIT_ASSERT(!loginError->Retriable);
    }

    Y_UNIT_TEST(ShouldRetrySchemeShardDescribeAfterPipeDisconnect) {
        // given
        TAsyncTestRuntime runtime;
        const ui64 schemeShardId = 72075186224037888ULL;
        ui32 attemptCount = 0;

        const NActors::TActorId mockSchemeShard = runtime.Register(new TMockSchemeShardActor(
            [&](const NActors::TActorId& sender,
                const NActors::TActorId& pipeServerId,
                ui64 cookie,
                const NKikimrSchemeOp::TDescribePath& request,
                const NActors::TActorContext& ctx)
            {
                ++attemptCount;
                if (attemptCount == 1) {
                    NTabletPipe::CloseServer(NActors::TActorIdentity(ctx.SelfID), pipeServerId);
                    return;
                }
                auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
                reply->Record.SetStatus(NKikimrScheme::StatusSuccess);
                reply->Record.SetPath(request.GetPath());
                ctx.Send(sender, reply.Release(), 0, cookie);
            }));
        runtime.RegisterService(
            MakeTabletResolverID(),
            runtime.Register(new TMockTabletResolverActor({{schemeShardId, mockSchemeShard}})));

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{
            .InitialDelay = TDuration::MilliSeconds(10),
            .MaxDelay = TDuration::MilliSeconds(50),
            .MaxAttempts = 3,
            .TotalTimeout = TDuration::Seconds(5),
            .UseJitter = false,
        };

        // when
        runtime.Register(new TCallTestActor<NAsync::TSchemeShard::TDescribeScheme>(
            replyEdge,
            NAsync::TSchemeShard::TDescribeScheme::TRequest{
                .TabletId = schemeShardId,
                .Path = "/Root/secret_key",
                .ReturnSecretValue = true,
            },
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<
            TEvAsyncTestResult<NAsync::TSchemeShard::TDescribeScheme::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(attemptCount, 2u);
        const auto* described = std::get_if<NKikimrScheme::TEvDescribeSchemeResult>(&reply->Get()->Result);
        UNIT_ASSERT(described != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(described->GetPath(), "/Root/secret_key");
    }

    Y_UNIT_TEST(ShouldIsolateConcurrentPipeCallsInsideSingleActor) {
        // given
        TAsyncTestRuntime runtime;
        const ui64 failingTabletId = 72075186224037888ULL;
        const ui64 healthyTabletId = 72075186224037889ULL;

        const NActors::TActorId failingSchemeShard = runtime.Register(new TMockSchemeShardActor(
            [](const NActors::TActorId&,
               const NActors::TActorId& pipeServerId,
               ui64,
               const NKikimrSchemeOp::TDescribePath&,
               const NActors::TActorContext& ctx)
            {
                NTabletPipe::CloseServer(NActors::TActorIdentity(ctx.SelfID), pipeServerId);
            }));

        const NActors::TActorId healthySchemeShard = runtime.Register(new TMockSchemeShardActor(
            [](const NActors::TActorId& sender,
               const NActors::TActorId&,
               ui64 cookie,
               const NKikimrSchemeOp::TDescribePath& request,
               const NActors::TActorContext& ctx)
            {
                auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
                reply->Record.SetStatus(NKikimrScheme::StatusSuccess);
                reply->Record.SetPath(request.GetPath());
                ctx.Send(sender, reply.Release(), 0, cookie);
            }));

        runtime.RegisterService(
            MakeTabletResolverID(),
            runtime.Register(new TMockTabletResolverActor({
                {failingTabletId, failingSchemeShard},
                {healthyTabletId, healthySchemeShard},
            })));

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{
            .InitialDelay = TDuration::MilliSeconds(10),
            .MaxDelay = TDuration::MilliSeconds(50),
            .MaxAttempts = 1,
            .TotalTimeout = TDuration::Seconds(5),
            .UseJitter = false,
        };

        // when
        runtime.Register(new TConcurrentPipesTestActor(
            replyEdge,
            NAsync::TSchemeShard::TDescribeScheme::TRequest{
                .TabletId = failingTabletId,
                .Path = "/Root/broken",
            },
            NAsync::TSchemeShard::TDescribeScheme::TRequest{
                .TabletId = healthyTabletId,
                .Path = "/Root/healthy",
            },
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<TEvAsyncTestResult<TConcurrentPipeResults>>(replyEdge);

        // then
        const auto* firstError = std::get_if<TError>(&reply->Get()->Result.First);
        UNIT_ASSERT(firstError != nullptr);
        UNIT_ASSERT(firstError->Retriable);

        const auto* secondResult = std::get_if<NKikimrScheme::TEvDescribeSchemeResult>(&reply->Get()->Result.Second);
        UNIT_ASSERT(secondResult != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(secondResult->GetPath(), "/Root/healthy");
    }

    Y_UNIT_TEST(ShouldReturnNotFoundAndRetryStatusNotAvailableForDescribeScheme) {
        // given
        TAsyncTestRuntime runtime;
        const ui64 schemeShardId = 72075186224037888ULL;
        ui32 attemptCount = 0;

        const NActors::TActorId mockSchemeShard = runtime.Register(new TMockSchemeShardActor(
            [&](const NActors::TActorId& sender,
                const NActors::TActorId&,
                ui64 cookie,
                const NKikimrSchemeOp::TDescribePath&,
                const NActors::TActorContext& ctx)
            {
                ++attemptCount;
                auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
                if (attemptCount == 1) {
                    reply->Record.SetStatus(NKikimrScheme::StatusNotAvailable);
                    reply->Record.SetReason("busy");
                } else {
                    reply->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
                    reply->Record.SetReason("deleted");
                }
                ctx.Send(sender, reply.Release(), 0, cookie);
            }));
        runtime.RegisterService(
            MakeTabletResolverID(),
            runtime.Register(new TMockTabletResolverActor({{schemeShardId, mockSchemeShard}})));

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{
            .InitialDelay = TDuration::MilliSeconds(5),
            .MaxDelay = TDuration::MilliSeconds(20),
            .MaxAttempts = 3,
            .TotalTimeout = TDuration::Seconds(5),
            .UseJitter = false,
        };

        // when
        runtime.Register(new TCallTestActor<NAsync::TSchemeShard::TDescribeScheme>(
            replyEdge,
            NAsync::TSchemeShard::TDescribeScheme::TRequest{
                .TabletId = schemeShardId,
                .Path = "/Root/deleted",
            },
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<
            TEvAsyncTestResult<NAsync::TSchemeShard::TDescribeScheme::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(attemptCount, 2u);
        UNIT_ASSERT(std::holds_alternative<TNotFound>(reply->Get()->Result));
    }

    Y_UNIT_TEST(ShouldReturnUsersFromSchemeShardDescribeLogin) {
        // given
        TAsyncTestRuntime runtime;
        const ui64 schemeShardId = 72075186224037888ULL;
        TString observedUserFilter;

        const NActors::TActorId mockSchemeShard = runtime.Register(new TMockSchemeShardActor(
            {},
            [&](const NActors::TActorId& sender,
                const NActors::TActorId&,
                ui64 cookie,
                const NKikimrScheme::TEvListUsers& request,
                const NActors::TActorContext& ctx)
            {
                observedUserFilter = request.GetUser();
                auto reply = MakeHolder<NSchemeShard::TEvSchemeShard::TEvListUsersResult>();
                auto* user = reply->Record.AddUsers();
                user->SetName("alice");
                ctx.Send(sender, reply.Release(), 0, cookie);
            }));
        runtime.RegisterService(
            MakeTabletResolverID(),
            runtime.Register(new TMockTabletResolverActor({{schemeShardId, mockSchemeShard}})));

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const TRetryPolicy retryPolicy{
            .MaxAttempts = 2,
            .TotalTimeout = TDuration::Seconds(5),
            .UseJitter = false,
        };

        // when
        runtime.Register(new TCallTestActor<NAsync::TSchemeShard::TDescribeLogin>(
            replyEdge,
            NAsync::TSchemeShard::TDescribeLogin::TRequest{
                .TabletId = schemeShardId,
                .User = "alice",
            },
            retryPolicy));
        auto reply = runtime.GrabEdgeEvent<
            TEvAsyncTestResult<NAsync::TSchemeShard::TDescribeLogin::TResult>>(replyEdge);

        // then
        UNIT_ASSERT_VALUES_EQUAL(observedUserFilter, "alice");
        const auto* listResult = std::get_if<NKikimrScheme::TEvListUsersResult>(&reply->Get()->Result);
        UNIT_ASSERT(listResult != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(listResult->UsersSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(listResult->GetUsers(0).GetName(), "alice");
    }

    Y_UNIT_TEST(ShouldCancelSchemeShardDescribeCleanlyOnPoisonPill) {
        // given
        TAsyncTestRuntime runtime;
        const ui64 schemeShardId = 72075186224037888ULL;
        bool requestObserved = false;
        bool unwound = false;

        const NActors::TActorId silentSchemeShard = runtime.Register(new TMockSchemeShardActor(
            [&](const NActors::TActorId&,
                const NActors::TActorId&,
                ui64,
                const NKikimrSchemeOp::TDescribePath&,
                const NActors::TActorContext&)
            {
                requestObserved = true;
            }));
        runtime.RegisterService(
            MakeTabletResolverID(),
            runtime.Register(new TMockTabletResolverActor({{schemeShardId, silentSchemeShard}})));

        const NActors::TActorId replyEdge = runtime.AllocateEdgeActor();
        const NActors::TActorId actorId = runtime.Register(
            new TCallTestActor<NAsync::TSchemeShard::TDescribeScheme>(
                replyEdge,
                NAsync::TSchemeShard::TDescribeScheme::TRequest{
                    .TabletId = schemeShardId,
                    .Path = "/Root/cancelled_pipe",
                },
                TRetryPolicy{.TotalTimeout = TDuration::Seconds(60), .UseJitter = false},
                &unwound));

        NActors::TDispatchOptions waitForRequest;
        waitForRequest.CustomFinalCondition = [&]() {
            return requestObserved;
        };
        runtime.DispatchEvents(waitForRequest);

        // when
        runtime.Send(actorId, replyEdge, new NActors::TEvents::TEvPoisonPill(), 0, true);
        NActors::TDispatchOptions waitForExit;
        waitForExit.CustomFinalCondition = [&]() {
            return runtime.FindActor(actorId) == nullptr;
        };
        runtime.DispatchEvents(waitForExit);

        // then
        UNIT_ASSERT(requestObserved);
        UNIT_ASSERT(unwound);
        UNIT_ASSERT(runtime.FindActor(actorId) == nullptr);
        UNIT_ASSERT(runtime.CaptureMailboxEvents(replyEdge.Hint(), replyEdge.NodeId()).empty());
    }
}

}
