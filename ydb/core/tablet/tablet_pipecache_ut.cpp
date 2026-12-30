#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TPipeCacheTest) {

    struct TEvCustomTablet {
        enum EEv {
            EvHelloRequest = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvHelloResponse,
            EvEnd
        };

        struct TEvHelloRequest : public TEventLocal<TEvHelloRequest, EvHelloRequest> {};
        struct TEvHelloResponse : public TEventLocal<TEvHelloResponse, EvHelloResponse> {
            TActorId ServerId;
            TActorId ClientId;
            TActorId Replica;

            TEvHelloResponse(const TActorId& serverId, const TActorId& clientId, TActorId replica = {})
                : ServerId(serverId)
                , ClientId(clientId)
                , Replica(replica)
            {}
        };
    };

    class TCustomTablet : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TCustomTablet>>, public NTabletFlatExecutor::TTabletExecutedFlat {
    public:
        TCustomTablet(const TActorId& tablet, TTabletStorageInfo* info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        { }

    private:
        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTabletPipe::TEvServerConnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                HFunc(TEvCustomTablet::TEvHelloRequest, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

        void Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev) {
            auto* msg = ev->Get();
            Y_ABORT_UNLESS(!ServerToClient.contains(msg->ServerId));
            ServerToClient[msg->ServerId] = msg->ClientId;
        }

        void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
            auto* msg = ev->Get();
            Y_ABORT_UNLESS(ServerToClient.contains(msg->ServerId));
            ServerToClient.erase(msg->ServerId);
        }

        void Handle(TEvCustomTablet::TEvHelloRequest::TPtr& ev, const TActorContext& ctx) {
            auto serverId = ev->Recipient;
            Y_ABORT_UNLESS(ServerToClient.contains(serverId));
            auto clientId = ServerToClient.at(serverId);
            ctx.Send(ev->Sender, NActors::NewEvent<TEvCustomTablet::TEvHelloResponse>(serverId, clientId));
        }

        void OnDetach(const TActorContext& ctx) override {
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr& ev, const TActorContext& ctx) override {
            Y_UNUSED(ev);
            return Die(ctx);
        }

        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
        }

    private:
        THashMap<TActorId, TActorId> ServerToClient;
    };


    Y_UNIT_TEST(TestIdleRefresh) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TCustomTablet(tablet, info);
            });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        size_t observedConnects = 0;
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Type == TEvTabletPipe::EvConnect) {
                ++observedConnects;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
        config->PipeRefreshTime = TDuration::Seconds(1);
        auto cacheActor = runtime.Register(CreatePipePerNodeCache(config));

        TActorId sender = runtime.AllocateEdgeActor();
        for (size_t i = 0; i < 20; ++i) {
            runtime.AdvanceCurrentTime(TDuration::Seconds(2));
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0,
                false)), 0, true);
            runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender);
        }

        UNIT_ASSERT_C(observedConnects > 10, "Observed only " << observedConnects << " tablet reconnects");
    }

    Y_UNIT_TEST(CacheExpiresAfterLastUnlink) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const ui64 tablet = TTestTxConfig::TxTablet0;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(tablet, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TCustomTablet(tablet, info);
            });
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvBoot, 1);
        runtime.DispatchEvents(options);

        auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
        config->PipeConfig.AllowFollower = true;
        config->PipeIdleTimeout = TDuration::Seconds(30);
        const auto cache = runtime.Register(CreatePipePerNodeCache(config));
        runtime.EnableScheduleForActor(cache);
        const auto first = runtime.AllocateEdgeActor();
        const auto second = runtime.AllocateEdgeActor();
        auto read = [&](TActorId sender) {
            runtime.Send(new IEventHandle(cache, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest, tablet, true)), 0, true);
            return runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender)->Get()->ClientId;
        };
        const auto client = read(first);
        UNIT_ASSERT_VALUES_EQUAL(read(second), client);
        bool disconnected = false;
        auto observer = runtime.AddObserver<TEvTabletPipe::TEvServerDisconnected>([&](auto& ev) {
            disconnected |= ev->Get()->ClientId == client;
        });

        runtime.Send(new IEventHandle(cache, first, new TEvPipeCache::TEvUnlink(tablet)), 0, true);
        runtime.SimulateSleep(TDuration::Minutes(1));
        UNIT_ASSERT(!disconnected);

        runtime.Send(new IEventHandle(cache, second, new TEvPipeCache::TEvUnlink(tablet)), 0, true);
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(read(first), client);
        runtime.Send(new IEventHandle(cache, first, new TEvPipeCache::TEvUnlink(tablet)), 0, true);
        runtime.SimulateSleep(TDuration::Seconds(15));
        UNIT_ASSERT(!disconnected);

        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(disconnected);
        UNIT_ASSERT_UNEQUAL(read(second), client);
    }

    class TReplica : public TActor<TReplica> {
    public:
        TReplica(ui64 tablet, bool leader)
            : TActor(&TThis::StateWork)
            , Leader(leader)
            , Acceptor(NTabletPipe::CreateConnectAcceptor(tablet))
        {}

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTabletPipe::TEvConnect, Handle);
                hFunc(TEvTabletPipe::TEvServerConnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDestroyed, Handle);
                hFunc(TEvCustomTablet::TEvHelloRequest, Handle);
            }
        }

        void Handle(TEvTabletPipe::TEvConnect::TPtr& ev) {
            Acceptor->Accept(ev, SelfId(), SelfId(), Leader);
        }

        void Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev) {
            Clients[ev->Get()->ServerId] = ev->Get()->ClientId;
        }

        void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
            Clients.erase(ev->Get()->ServerId);
        }

        void Handle(TEvTabletPipe::TEvServerDestroyed::TPtr& ev) {
            Acceptor->Erase(ev);
        }

        void Handle(TEvCustomTablet::TEvHelloRequest::TPtr& ev) {
            Send(ev->Sender, new TEvCustomTablet::TEvHelloResponse(ev->Recipient, Clients.at(ev->Recipient), SelfId()));
        }

        const bool Leader;
        const THolder<NTabletPipe::IConnectAcceptor> Acceptor;
        THashMap<TActorId, TActorId> Clients;
    };

    struct TPoolFixture {
        static constexpr ui64 Tablet = TTestTxConfig::TxTablet0;
        using TEndpoint = TEvTabletResolver::TEvForwardResult::TEndpoint;

        TTestBasicRuntime Runtime;
        TVector<TEndpoint> Endpoints;
        TActorId Cache;
        TTestActorRuntime::TEventObserverHolder Resolver;

        TPoolFixture() {
            SetupTabletServices(Runtime);
            Resolver = Runtime.AddObserver<TEvTabletResolver::TEvForward>([this](auto& ev) {
                const auto& request = *ev->Get();
                if (ev->Sender != Cache) {
                    return;
                }
                UNIT_ASSERT_VALUES_EQUAL(request.MaxEndpoints, 3u);
                UNIT_ASSERT(!Endpoints.empty());
                const auto& first = Endpoints.front();
                auto result = MakeHolder<TEvTabletResolver::TEvForwardResult>(Tablet, first.TabletActor, first.Tablet, 1);
                for (const auto& endpoint : Endpoints) {
                    if (result->Endpoints.size() == request.MaxEndpoints) {
                        break;
                    }
                    result->Endpoints.push_back(endpoint);
                }
                Runtime.SendAsync(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), result.Release(), 0, ev->Cookie));
                ev.Reset();
            });
            auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
            config->PipeConfig.AllowFollower = true;
            config->MaxActiveClients = 3;
            config->PipeIdleTimeout = TDuration::Seconds(10);
            config->PipeRefreshTime = TDuration::Seconds(2);
            Cache = Runtime.Register(CreatePipePerNodeCache(config));
            Runtime.EnableScheduleForActor(Cache);
        }

        TEndpoint AddReplica(bool leader = false) {
            const auto actor = Runtime.Register(new TReplica(Tablet, leader));
            Endpoints.push_back({actor, actor, leader});
            return Endpoints.back();
        }

        void Send(TActorId peer, IEventBase* ev) {
            Runtime.Send(new IEventHandle(Cache, peer, ev), 0, true);
        }

        TActorId Subscribe(ui64 cookie = 0) {
            const auto peer = Runtime.AllocateEdgeActor();
            Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, Tablet, true, cookie));
            return peer;
        }

        THolder<TEvCustomTablet::TEvHelloResponse> Receive(TActorId peer) {
            return Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer)->Release();
        }

        void Unlink(TActorId peer) {
            Send(peer, new TEvPipeCache::TEvUnlink(Tablet));
        }
    };

    Y_UNIT_TEST(PoolBoundsConnectingPipesAndBalancesNewSubscriptions) {
        TPoolFixture f;
        for (size_t i = 0; i < 100; ++i) {
            f.AddReplica();
        }
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        TVector<TActorId> peers;
        for (size_t i = 0; i < 32; ++i) {
            peers.push_back(f.Subscribe());
        }
        f.Runtime.WaitFor("three concurrent connects", [&] { return connects.size() >= 3; }, TDuration::Seconds(5));
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 3u);
        THashSet<TActorId> endpoints;
        THashSet<TActorId> clients;
        for (const auto& ev : connects) {
            endpoints.insert(ev->GetRecipientRewrite());
            clients.insert(ev->Sender);
        }
        UNIT_ASSERT_VALUES_EQUAL(endpoints.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(clients.size(), 3u);
        connects.Stop().Unblock();
        for (const auto& peer : peers) {
            f.Receive(peer);
        }

        THashMap<TActorId, size_t> distribution;
        for (size_t i = 0; i < 12; ++i) {
            const auto peer = peers.emplace_back(f.Subscribe(42));
            const auto result = f.Receive(peer);
            UNIT_ASSERT(endpoints.contains(result->Replica));
            UNIT_ASSERT_VALUES_EQUAL(result->Replica.NodeId(), f.Runtime.GetNodeId());
            ++distribution[result->Replica];
            f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
                {.AutoConnect = false, .Subscribe = false}));
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->ClientId, result->ClientId);
        }
        UNIT_ASSERT_VALUES_EQUAL(distribution.size(), 3u);
        for (const auto& [_, count] : distribution) {
            UNIT_ASSERT_VALUES_EQUAL(count, 4u);
        }

        THashSet<TActorId> disconnected;
        auto observer = f.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](const auto& ev) {
            disconnected.insert(ev->Get()->ClientId);
        });
        for (const auto& peer : peers) {
            f.Unlink(peer);
        }
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT(disconnected == clients);
    }

    Y_UNIT_TEST(PoolRefreshKeepsSubscriptionsAndFallsBackToLeader) {
        TPoolFixture f;
        const auto first = f.AddReplica();
        const auto peer = f.Subscribe(77);
        const auto client = f.Receive(peer)->ClientId;
        const auto other = f.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(other)->ClientId, client);

        const auto second = f.AddReplica();
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        const auto third = f.Subscribe();
        f.Receive(third);
        THashSet<TActorId> replicas;
        for (size_t i = 0; i < 6; ++i) {
            const auto subscriber = f.Subscribe();
            replicas.insert(f.Receive(subscriber)->Replica);
            f.Unlink(subscriber);
        }
        UNIT_ASSERT(replicas.contains(first.Tablet));
        UNIT_ASSERT(replicas.contains(second.Tablet));

        f.Endpoints.clear();
        const auto leader = f.AddReplica(true);
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        const auto refresh = f.Subscribe();
        const auto refreshClient = f.Receive(refresh)->ClientId;
        f.Unlink(refresh);
        const auto fallback = f.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(fallback)->Replica, leader.Tablet);

        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->ClientId, client);

        f.Runtime.Send(new IEventHandle(client, peer, new TEvents::TEvPoisonPill()), 0, true);
        auto failure = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(peer);
        UNIT_ASSERT_VALUES_EQUAL(failure->Cookie, 77u);
        UNIT_ASSERT(failure->Get()->Connected);
        UNIT_ASSERT(!failure->Get()->NotDelivered);
        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT(!f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::MilliSeconds(10)));

        const auto current = f.Subscribe();
        const auto currentClient = f.Receive(current)->ClientId;
        f.Send(current, new TEvPipeCache::TEvForcePipeReconnect(f.Tablet));
        f.Unlink(fallback);
        f.Unlink(current);
        const auto renewed = f.Subscribe();
        const auto renewedClient = f.Receive(renewed)->ClientId;
        UNIT_ASSERT_UNEQUAL(currentClient, renewedClient);
        UNIT_ASSERT_UNEQUAL(refreshClient, renewedClient);
        f.Runtime.Send(new IEventHandle(f.Cache, currentClient,
            new TEvTabletPipe::TEvClientDestroyed(f.Tablet, currentClient, {})), 0, true);
        f.Send(renewed, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(renewed)->ClientId, renewedClient);
    }

    Y_UNIT_TEST(PoolRefreshKeepsServingWhenAllSlotsHaveSubscribers) {
        TPoolFixture f;
        THashSet<TActorId> connected;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK) {
                connected.insert(ev->Get()->ClientId);
            }
        });
        THashMap<TActorId, TVector<TActorId>> peersByClient;
        const auto subscribe = [&] {
            const auto peer = f.Subscribe();
            auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            peersByClient[reply->Get()->ClientId].push_back(peer);
            return reply->Get()->ClientId;
        };
        for (size_t i = 0; i < 3; ++i) {
            f.AddReplica();
            subscribe();
        }
        f.Runtime.WaitFor("three connected pipes", [&] { return connected.size() == 3; }, TDuration::Seconds(5));
        for (size_t i = 0; i < 3; ++i) {
            subscribe();
        }
        UNIT_ASSERT_VALUES_EQUAL(peersByClient.size(), 3u);

        f.Endpoints.clear();
        const auto preferred = f.AddReplica();
        TActorId replacement;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == preferred.Tablet) {
                replacement = ev->Sender;
            }
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        subscribe(); // Trigger refresh.
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const auto fallback = subscribe();
        UNIT_ASSERT(connected.contains(fallback));
        UNIT_ASSERT(!replacement);

        const auto retired = FindIf(peersByClient, [&](const auto& item) { return item.first != fallback; });
        UNIT_ASSERT(retired != peersByClient.end());
        for (const auto& peer : retired->second) {
            f.Unlink(peer);
        }
        f.Runtime.WaitFor("preferred pipe to connect", [&] {
            return replacement && connected.contains(replacement);
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(subscribe(), replacement);
    }

    Y_UNIT_TEST(PoolRetriesUnsentRequestsWhenSelectedFollowerIsPromoted) {
        TPoolFixture f;
        // The resolver still advertises this replica as a follower, but the
        // tablet has become leader by the time the client completes its connect.
        const auto promoted = f.AddReplica(true);
        f.Endpoints.back().Leader = false;
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == promoted.Tablet;
        });
        const auto peer = f.Subscribe(42);
        f.Runtime.WaitFor("first follower connect", [&] { return connects.size() == 1; }, TDuration::Seconds(5));
        const auto firstClient = connects.front()->Sender;
        const auto joinedPeer = f.Runtime.AllocateEdgeActor();
        f.Send(joinedPeer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = true}));
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        bool connectFailed = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->Get()->ClientId == firstClient) {
                UNIT_ASSERT_UNEQUAL(ev->Get()->Status, NKikimrProto::OK);
                connectFailed = true;
            }
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> deliveryProblems(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == peer || ev->GetRecipientRewrite() == joinedPeer;
        });
        f.Endpoints.erase(f.Endpoints.begin());
        connects.Stop().Unblock();

        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT(connectFailed);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        auto joinedReply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(joinedPeer, TDuration::Seconds(2));
        UNIT_ASSERT(joinedReply);
        UNIT_ASSERT_VALUES_EQUAL(joinedReply->Get()->ClientId, reply->Get()->ClientId);
        UNIT_ASSERT(deliveryProblems.empty());

        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->ClientId, reply->Get()->ClientId);
    }

    Y_UNIT_TEST(PoolStopsRetryingAfterConnectionBudgetIsExhausted) {
        TPoolFixture f;
        const auto promoted = f.AddReplica(true);
        f.Endpoints.back().Leader = false;
        size_t connectAttempts = 0;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == promoted.Tablet) {
                ++connectAttempts;
            }
        });
        const auto peer = f.Subscribe(42);
        const auto failure = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(failure);
        UNIT_ASSERT_VALUES_EQUAL(failure->Cookie, 42u);
        UNIT_ASSERT(failure->Get()->NotDelivered);
        UNIT_ASSERT(!failure->Get()->Connected);
        UNIT_ASSERT_VALUES_EQUAL(connectAttempts, 1 + TPipePerNodeCacheConfig::DefaultPipeConfig().RetryPolicy.RetryLimitCount);
    }

    Y_UNIT_TEST(PoolExpiresConnectingPipeAfterUnlink) {
        TPoolFixture f;
        const auto replica = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("connection attempt", [&] { return !connects.empty(); }, TDuration::Seconds(5));
        const auto expiredClient = connects.front()->Sender;

        bool retired = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->Get()->ClientId == expiredClient) {
                UNIT_ASSERT_UNEQUAL(ev->Get()->Status, NKikimrProto::OK);
                retired = true;
            }
        });
        f.Unlink(peer);
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT(retired);

        connects.Stop().Unblock();
        const auto nextPeer = f.Subscribe();
        const auto reply = f.Receive(nextPeer);
        UNIT_ASSERT_VALUES_EQUAL(reply->Replica, replica.Tablet);
        UNIT_ASSERT_UNEQUAL(reply->ClientId, expiredClient);
    }

    Y_UNIT_TEST(TestTabletNode) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
        config->PipeRefreshTime = TDuration::Seconds(1);
        auto cacheActor = runtime.Register(CreatePipePerNodeCache(config));

        TActorId sender = runtime.AllocateEdgeActor();

        runtime.Send(IEventHandle::Create(cacheActor, sender, NActors::NewEvent<TEvPipeCache::TEvGetTabletNode>(TTestTxConfig::TxTablet0)));
        auto ev1 = runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->TabletId, TTestTxConfig::TxTablet0);
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->NodeId, 0);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TCustomTablet(tablet, info);
            });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        runtime.Send(IEventHandle::Create(cacheActor, sender, NActors::NewEvent<TEvPipeCache::TEvGetTabletNode>(TTestTxConfig::TxTablet0)));
        auto ev2 = runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->TabletId, TTestTxConfig::TxTablet0);
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->NodeId, runtime.GetNodeId(0));
    }

    Y_UNIT_TEST(TestAutoConnect) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TCustomTablet(tablet, info);
            });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
        auto cacheActor = runtime.Register(CreatePipePerNodeCache(config));

        TActorId sender = runtime.AllocateEdgeActor();

        size_t observedRequests = 0;
        auto observeRequests = runtime.AddObserver<TEvCustomTablet::TEvHelloRequest>(
            [&](TEvCustomTablet::TEvHelloRequest::TPtr&) {
                ++observedRequests;
            });

        TActorId client1;
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .Subscribe = true,
                    .SubscribeCookie = 1,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender);
            client1 = ev->Get()->ClientId;
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 1u);
        }

        // Resubscribe which will also change cookie
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .Subscribe = true,
                    .SubscribeCookie = 2,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ClientId, client1);
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 2u);
        }

        // Test forward without auto-connect or subscribe will use pipe that is currently subscribed
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .AutoConnect = false,
                    .Subscribe = false,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ClientId, client1);
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 3u);
        }

        // Test that killing the client triggers TEvDeliveryProblem with Cookie==2
        {
            runtime.Send(new IEventHandle(client1, sender, new TEvents::TEvPoison), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 2u);
        }

        // Test forward without auto-connect or subscribe will not create a new client
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .AutoConnect = false,
                    .Subscribe = false,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(!ev);
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 3u);
        }

        // Test forward with auto-connect but without subscribe will create and use a new client
        TActorId client2;
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .Subscribe = false,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(ev);
            client2 = ev->Get()->ClientId;
            UNIT_ASSERT(client2 != client1);
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 4u);
        }

        // Test forward without auto-connect or subscribe will not use pipe that is active but not subscribed
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .AutoConnect = false,
                    .Subscribe = false,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(!ev);
            UNIT_ASSERT_VALUES_EQUAL(observedRequests, 4u);
        }

        // Test that killing the new client does not trigger TEvDeliveryProblem
        {
            runtime.Send(new IEventHandle(client2, sender, new TEvents::TEvPoison), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(!ev);
        }
    }
}

} // namespace NKikimr
