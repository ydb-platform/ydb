#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/interconnect/interconnect_impl.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/is_in.h>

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
            ctx.Send(ev->Sender, NActors::NewEvent<TEvCustomTablet::TEvHelloResponse>(serverId, clientId, SelfId()));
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

    Y_UNIT_TEST(SinglePipeKeepsQueuedOneShotUntilItConnects) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const ui64 tablet = TTestTxConfig::TxTablet0;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(tablet, TTabletTypes::Dummy),
            [](const TActorId& systemActor, TTabletStorageInfo* info) {
                return new TCustomTablet(systemActor, info);
            });
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvBoot, 1);
        runtime.DispatchEvents(options);

        auto config = MakeIntrusive<TPipePerNodeCacheConfig>();
        config->PipeIdleTimeout = TDuration::Seconds(10);
        const auto cache = runtime.Register(CreatePipePerNodeCache(config));
        runtime.EnableScheduleForActor(cache);
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(runtime);
        const auto peer = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(cache, peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, tablet, false)), 0, true);
        runtime.WaitFor("single pipe handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(2));
        runtime.SimulateSleep(TDuration::Seconds(11));
        connects.Stop().Unblock();
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2)));
    }

    class TReplica : public TActor<TReplica> {
    public:
        TReplica(ui64 tablet, bool leader, bool ready, bool legacy, bool supportsStateWatch)
            : TActor(&TThis::StateWork)
            , Tablet(tablet)
            , Leader(leader)
            , Legacy(legacy)
            , SupportsStateWatch(supportsStateWatch)
            , Ready(ready)
            , Acceptor(NTabletPipe::CreateConnectAcceptor(tablet))
        {}

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTabletPipe::TEvConnect, Handle);
                hFunc(TEvTabletPipe::TEvServerConnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                hFunc(TEvTabletPipe::TEvServerDestroyed, Handle);
                hFunc(TEvTablet::TEvTabletStateSubscribe, Handle);
                hFunc(TEvTablet::TEvTabletStateUnsubscribe, Handle);
                hFunc(TEvTablet::TEvPing, Handle);
                hFunc(TEvCustomTablet::TEvHelloRequest, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvTabletPipe::TEvConnect::TPtr& ev) {
            if (Ready) {
                Acceptor->Accept(ev, SelfId(), SelfId(), Leader);
            } else if (Leader) {
                if (Legacy) {
                    auto& record = ev->Get()->Record;
                    record.SetFeatures(record.GetFeatures() & ~NKikimrTabletPipe::FEATURE_IMMEDIATE_CONNECT);
                }
                Acceptor->Enqueue(ev, SelfId());
            } else {
                Acceptor->Reject(ev, SelfId(), NKikimrProto::TRYLATER, false);
            }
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

        void Handle(TEvents::TEvWakeup::TPtr&) {
            Ready = true;
            Acceptor->Activate(SelfId(), SelfId(), Leader);
            for (const auto& [actor, seqNo] : Watchers) {
                SendState(actor, seqNo);
            }
        }

        void Handle(TEvTablet::TEvTabletStateSubscribe::TPtr& ev) {
            if (!SupportsStateWatch) {
                return;
            }
            const auto seqNo = ev->Get()->Record.GetSeqNo();
            Watchers[ev->Sender] = seqNo;
            SendState(ev->Sender, seqNo);
        }

        void Handle(TEvTablet::TEvTabletStateUnsubscribe::TPtr& ev) {
            if (const auto* seqNo = Watchers.FindPtr(ev->Sender); seqNo && *seqNo == ev->Get()->Record.GetSeqNo()) {
                Watchers.erase(ev->Sender);
            }
        }

        void Handle(TEvTablet::TEvPing::TPtr& ev) {
            ui64 flags = Leader ? TEvTablet::TEvPong::FlagLeader : TEvTablet::TEvPong::FlagFollower;
            if (!Ready && !Legacy) {
                flags |= TEvTablet::TEvPong::FlagBoot;
            }
            Send(ev->Sender, new TEvTablet::TEvPong(Tablet, flags), 0, ev->Cookie);
        }

        void SendState(TActorId actor, ui64 seqNo) {
            using TState = NKikimrTabletBase::TEvTabletStateUpdate;
            Send(actor, new TEvTablet::TEvTabletStateUpdate(Tablet, seqNo,
                Ready ? TState::StateActive : TState::StateBooting, SelfId()));
        }

        const ui64 Tablet;
        const bool Leader;
        const bool Legacy;
        const bool SupportsStateWatch;
        bool Ready;
        const THolder<NTabletPipe::IConnectAcceptor> Acceptor;
        THashMap<TActorId, TActorId> Clients;
        THashMap<TActorId, ui64> Watchers;
    };

    struct TPoolFixture {
        static constexpr ui64 Tablet = TTestTxConfig::TxTablet0;
        static constexpr ui64 ResolveEpoch = 42;
        using TEndpoint = TEvTabletResolver::TEvForwardResult::TEndpoint;

        TTestBasicRuntime Runtime;
        TVector<TEndpoint> Endpoints;
        TActorId Cache;
        TTestActorRuntime::TEventObserverHolder Resolver;
        ui64 CacheEpoch = ResolveEpoch;
        bool UseResolverPriority = false;

        explicit TPoolFixture(ui32 nodes = 1, std::optional<ui32> retryLimit = {})
            : Runtime(nodes)
        {
            SetupTabletServices(Runtime);
            Resolver = Runtime.AddObserver<TEvTabletResolver::TEvForward>([this](auto& ev) {
                const auto& request = *ev->Get();
                if (ev->Sender != Cache) {
                    return;
                }
                UNIT_ASSERT_VALUES_EQUAL(request.MaxEndpoints, 3u);
                auto endpoints = Endpoints;
                if (!request.ResolveFlags.AllowFollower()) {
                    endpoints.erase(std::remove_if(endpoints.begin(), endpoints.end(), [](const auto& endpoint) {
                        return !endpoint.Leader;
                    }), endpoints.end());
                }
                if (endpoints.empty()) {
                    Runtime.SendAsync(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                        new TEvTabletResolver::TEvForwardResult(NKikimrProto::ERROR, Tablet), 0, ev->Cookie));
                    ev.Reset();
                    return;
                }
                const auto unavailable = std::stable_partition(endpoints.begin(), endpoints.end(), [&](const auto& endpoint) {
                    return !IsIn(request.UnavailableTablets, endpoint.Tablet);
                });
                if (unavailable != endpoints.begin()) {
                    endpoints.erase(unavailable, endpoints.end());
                }
                const auto avoided = std::stable_partition(endpoints.begin(), endpoints.end(), [&](const auto& endpoint) {
                    return !IsIn(request.AvoidTablets, endpoint.Tablet);
                });
                if (avoided != endpoints.begin()) {
                    endpoints.erase(avoided, endpoints.end());
                }
                if (UseResolverPriority) {
                    const auto priority = [&](const auto& endpoint) {
                        return request.ResolveFlags.GetTabletPriority(endpoint.Tablet.NodeId() == Runtime.GetNodeId(), true, !endpoint.Leader);
                    };
                    ui32 best = 0;
                    for (const auto& endpoint : endpoints) {
                        best = Max(best, priority(endpoint));
                    }
                    endpoints.erase(std::remove_if(endpoints.begin(), endpoints.end(), [&](const auto& endpoint) {
                        return priority(endpoint) != best;
                    }), endpoints.end());
                }
                const auto& first = endpoints.front();
                auto result = MakeHolder<TEvTabletResolver::TEvForwardResult>(Tablet, first.TabletActor, first.Tablet, CacheEpoch);
                for (const auto& endpoint : endpoints) {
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
            if (retryLimit) {
                config->PipeConfig.RetryPolicy.RetryLimitCount = *retryLimit;
            }
            config->MaxActiveClients = 3;
            config->PipeIdleTimeout = TDuration::Seconds(10);
            config->PipeRefreshTime = TDuration::Seconds(2);
            Cache = Runtime.Register(CreatePipePerNodeCache(config));
            Runtime.EnableScheduleForActor(Cache);
        }

        TEndpoint AddReplica(bool leader = false, ui32 nodeIndex = 0, bool ready = true, bool legacy = false, bool supportsStateWatch = true) {
            const auto actor = Runtime.Register(new TReplica(Tablet, leader, ready, legacy, supportsStateWatch), nodeIndex);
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
        THashSet<TActorId> established;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (clients.contains(ev->Get()->ClientId) && ev->Get()->Status == NKikimrProto::OK) {
                established.insert(ev->Get()->ClientId);
            }
        });
        connects.Stop().Unblock();
        f.Runtime.WaitFor("three ready pipes", [&] { return established.size() == clients.size(); }, TDuration::Seconds(5));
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
        bool leaderConnected = false;
        const auto leaderConnections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            leaderConnected |= ev->GetRecipientRewrite() == f.Cache
                && ev->Get()->Status == NKikimrProto::OK && ev->Get()->Leader;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        const auto refresh = f.Subscribe();
        const auto refreshClient = f.Receive(refresh)->ClientId;
        f.Unlink(refresh);
        f.Runtime.WaitFor("leader handshake", [&] { return leaderConnected; }, TDuration::Seconds(5));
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
        UNIT_ASSERT_VALUES_EQUAL(failure->Get()->TabletActor, first.TabletActor);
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

    Y_UNIT_TEST_TWIN(PoolRefreshKeepsServingWhenAllSlotsHaveSubscribers, ReleaseFallback) {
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
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == preferred.Tablet;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        subscribe(); // Trigger refresh.
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const auto fallback = subscribe();
        UNIT_ASSERT(connected.contains(fallback));
        UNIT_ASSERT(connects.empty());

        if (ReleaseFallback) {
            for (const auto& peer : peersByClient.at(fallback)) {
                f.Unlink(peer);
            }
            f.Runtime.SimulateSleep(TDuration::Seconds(3));
            const auto sender = f.Runtime.AllocateEdgeActor();
            f.Send(sender, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
            UNIT_ASSERT(f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(sender, TDuration::Seconds(2)));
            f.Runtime.WaitFor("idle fallback to make room for a preferred handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(2));
            const auto replacement = connects.front()->Sender;
            connects.Stop().Unblock();
            f.Runtime.WaitFor("preferred pipe to connect", [&] { return connected.contains(replacement); }, TDuration::Seconds(2));
            UNIT_ASSERT_VALUES_EQUAL(subscribe(), replacement);
            return;
        }

        const auto retired = FindIf(peersByClient, [&](const auto& item) { return item.first != fallback; });
        UNIT_ASSERT(retired != peersByClient.end());
        const auto closed = retired->first;
        for (const auto& peer : retired->second) {
            f.Unlink(peer);
        }
        f.Runtime.WaitFor("preferred handshake to start", [&] { return connects.size() == 1; }, TDuration::Seconds(10));
        const auto replacement = connects.front()->Sender;

        const auto fallbackPeer = peersByClient.at(fallback).front();
        f.Runtime.Send(new IEventHandle(fallback, fallbackPeer, new TEvents::TEvPoisonPill()), 0, true);
        UNIT_ASSERT(f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(fallbackPeer, TDuration::Seconds(2)));
        const auto recovered = subscribe();
        UNIT_ASSERT(connected.contains(recovered));
        UNIT_ASSERT_UNEQUAL(recovered, fallback);
        UNIT_ASSERT_UNEQUAL(recovered, closed);

        connects.Stop().Unblock();
        f.Runtime.WaitFor("preferred pipe to connect", [&] {
            return replacement && connected.contains(replacement);
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(subscribe(), replacement);
    }

    Y_UNIT_TEST_TWIN(PoolRefreshReclaimsIdleSlots, AllIdle) {
        TPoolFixture f;
        THashSet<TActorId> connected;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK) {
                connected.insert(ev->Get()->ClientId);
            }
        });
        THashMap<TActorId, TVector<TActorId>> peers;
        auto subscribe = [&] {
            const auto peer = f.Subscribe();
            const auto client = f.Receive(peer)->ClientId;
            peers[client].push_back(peer);
            return client;
        };
        f.AddReplica();
        const auto idle = subscribe();
        for (size_t i = 0; i < 2; ++i) {
            f.AddReplica();
            subscribe();
        }
        f.Runtime.WaitFor("three ready pipes", [&] { return connected.size() == 3; }, TDuration::Seconds(5));
        for (size_t i = 0; i < 3; ++i) {
            subscribe();
        }
        UNIT_ASSERT_VALUES_EQUAL(peers.size(), 3u);
        for (const auto& [client, subscribers] : peers) {
            if (AllIdle || client == idle) {
                for (const auto& peer : subscribers) {
                    f.Unlink(peer);
                }
            }
        }

        f.Endpoints.clear();
        const auto preferred = f.AddReplica();
        bool closedIdle = false;
        const auto destroyed = f.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](const auto& ev) {
            closedIdle |= AllIdle ? connected.contains(ev->Get()->ClientId) : ev->Get()->ClientId == idle;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        f.Send(f.Runtime.AllocateEdgeActor(), new TEvPipeCache::TEvGetTabletNode(f.Tablet));
        f.Runtime.WaitFor("idle pipe to free its slot", [&] { return closedIdle; }, TDuration::Seconds(2));
        f.Runtime.WaitFor("preferred replica to connect", [&] { return connected.size() == 4; }, TDuration::Seconds(7));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, preferred.Tablet);
    }

    Y_UNIT_TEST_TWIN(PoolRetriesUnsentRequestsWhenSelectedFollowerIsPromoted, Booting) {
        TPoolFixture f;
        // The resolver still advertises this replica as a follower, but the
        // tablet has become leader by the time the client completes its connect.
        const auto promoted = f.AddReplica(true, 0, !Booting);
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
        bool promotionReported = false;
        const auto promotions = f.Runtime.AddObserver<TEvTabletResolver::TEvTabletProblem>([&](const auto& ev) {
            promotionReported |= ev->Get()->Actor == promoted.Tablet
                && ev->Get()->Reason == TEvTabletResolver::TEvTabletProblem::EReason::FollowerPromoted;
        });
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
        UNIT_ASSERT(promotionReported);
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

    Y_UNIT_TEST(PoolRetriesUntilTheOnlyLeaderFinishesBooting) {
        TPoolFixture f(1, 1);
        const auto leader = f.AddReplica(true, 0, false);
        size_t notReady = 0;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            notReady += ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY;
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> problems(f.Runtime);
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("activation polling beyond the normal retry budget", [&] { return notReady >= 3; }, TDuration::Seconds(5));
        f.Runtime.SimulateSleep(TDuration::Seconds(40));
        UNIT_ASSERT(problems.empty());
        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
    }

    Y_UNIT_TEST(PoolReusesDiscoveryWhenEarlierCallersUnlink) {
        TPoolFixture f;
        const auto replica = f.AddReplica();
        TBlockEvents<TEvTabletResolver::TEvForwardResult> replies(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == f.Cache;
        });
        const auto first = f.Subscribe();
        f.Runtime.WaitFor("initial lookup reply", [&] { return replies.size() == 1; }, TDuration::Seconds(2));
        f.Unlink(first);
        for (size_t i = 0; i < 5; ++i) {
            f.Unlink(f.Subscribe());
        }
        const auto peer = f.Subscribe();
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1u);
        replies.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->Replica, replica.Tablet);
    }

    Y_UNIT_TEST_TWIN(PoolWaitsForActivationOfOneShotRequests, Unlinked) {
        TPoolFixture f(1, 1);
        const auto leader = f.AddReplica(true, 0, false);
        const auto peer = f.Runtime.AllocateEdgeActor();
        size_t attempts = 0;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            attempts += ev->GetRecipientRewrite() == leader.Tablet;
        });
        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet, false));
        f.Runtime.WaitFor("connection attempts during boot", [&] { return attempts >= 3; }, TDuration::Seconds(2));
        if (Unlinked) {
            f.Send(peer, new TEvPipeCache::TEvUnlink(0));
            const auto sent = attempts;
            f.Runtime.SimulateSleep(TDuration::Seconds(2));
            UNIT_ASSERT_VALUES_EQUAL(attempts, sent);
        } else {
            f.Runtime.SimulateSleep(TDuration::Seconds(40));
            f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
            UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->Replica, leader.Tablet);
        }
    }

    Y_UNIT_TEST_TWIN(PoolStopsNodeLookupWhenTheLeaderKeepsBooting, Unlinked) {
        TPoolFixture f(1, 1);
        const auto leader = f.AddReplica(true, 0, false);
        const auto peer = f.Runtime.AllocateEdgeActor();
        size_t attempts = 0;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            attempts += ev->GetRecipientRewrite() == leader.Tablet;
        });
        f.Send(peer, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
        f.Runtime.SimulateSleep(TDuration::Seconds(40));
        UNIT_ASSERT(attempts > 3);

        if (Unlinked) {
            f.Send(peer, new TEvPipeCache::TEvUnlink(0));
        } else {
            const auto lookup = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(peer, TDuration::Seconds(90));
            UNIT_ASSERT(lookup);
            UNIT_ASSERT_VALUES_EQUAL(lookup->Get()->NodeId, 0u);
        }
        const auto finishedAttempts = attempts;
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(attempts, finishedAttempts);

        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, leader.Tablet);
    }

    Y_UNIT_TEST(PoolWaitsForAPromotedFollowerToRegisterAsLeader) {
        TPoolFixture f(1, 1);
        const auto leader = f.AddReplica(true, 0, false);
        f.Endpoints.back().Leader = false;
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> problems(f.Runtime);
        bool promotion = false;
        const auto observer = f.Runtime.AddObserver<TEvTabletResolver::TEvTabletProblem>([&](const auto& ev) {
            if (ev->Get()->Actor == leader.Tablet
                    && ev->Get()->Reason == TEvTabletResolver::TEvTabletProblem::EReason::FollowerPromoted) {
                promotion = true;
                f.Endpoints.clear();
            }
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("promotion during boot", [&] { return promotion; }, TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT(problems.empty());

        f.Endpoints = {leader};
        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
    }

    Y_UNIT_TEST(PoolStopsBackgroundReconnectsUntilAnotherReadArrives) {
        TPoolFixture f;
        const auto follower = f.AddReplica();
        const auto peer = f.Subscribe();
        const auto original = f.Receive(peer);
        f.Endpoints.clear();
        const auto leader = f.AddReplica(true, 0, false);

        size_t attempts = 0;
        bool limitAttempts = true;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == leader.Tablet && ++attempts > 1 && limitAttempts) {
                ev.Reset();
            }
        });
        f.Runtime.Send(new IEventHandle(original->ServerId, follower.Tablet, new TEvTabletPipe::TEvShutdown()), 0, true);
        f.Runtime.WaitFor("background handshake", [&] { return attempts != 0; }, TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(attempts, 1u);

        limitAttempts = false;
        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, leader.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2u);
    }

    Y_UNIT_TEST(PoolStopsBackgroundReplacementRetriesWhileFallbackServes) {
        TPoolFixture f;
        const auto follower = f.AddReplica();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, follower.Tablet);
        f.Endpoints.clear();
        const auto leader = f.AddReplica(true, 0, false);

        size_t attempts = 0;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            attempts += ev->GetRecipientRewrite() == leader.Tablet;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, follower.Tablet);
        f.Runtime.WaitFor("background replacement handshake", [&] { return attempts != 0; }, TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(attempts, 1u);

        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, follower.Tablet);
        f.Runtime.WaitFor("new demand to retry replacement", [&] { return attempts == 2; }, TDuration::Seconds(2));
    }

    Y_UNIT_TEST_TWIN(PoolTriesAnotherReplicaWhileLeaderIsBooting, FollowerStalls) {
        TPoolFixture f(1, 1);
        f.UseResolverPriority = true;
        const auto leader = f.AddReplica(true, 0, false);
        const auto follower = f.AddReplica();
        f.Endpoints = {leader};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return FollowerStalls && ev->GetRecipientRewrite() == follower.Tablet;
        });
        size_t notReady = 0;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY) {
                ++notReady;
                f.Endpoints = {leader, follower};
            }
        });
        const auto peer = f.Subscribe();
        if (FollowerStalls) {
            f.Runtime.WaitFor("alternate handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(2));
            f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        }
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, FollowerStalls ? leader.Tablet : follower.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(notReady, 1u);
    }

    Y_UNIT_TEST(PoolDiscoversMoreFollowersWhilePollingBootingLeader) {
        TPoolFixture f(1, 1);
        f.UseResolverPriority = true;
        const auto leader = f.AddReplica(true, 0, false);
        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        f.Endpoints = {leader};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        size_t notReady = 0;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY) {
                ++notReady;
                f.Endpoints = {leader, stalled, healthy};
            }
        });
        const auto peer = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(notReady, 2u);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
    }

    Y_UNIT_TEST_TWIN(PoolKeepsAnActivationSlotDuringAFollowerBurst, LeaderBecomesReady) {
        TPoolFixture f;
        f.UseResolverPriority = true;
        const auto leader = f.AddReplica(true, 0, false);
        TVector<TPoolFixture::TEndpoint> replicas{leader};
        for (size_t i = 0; i < 3; ++i) {
            replicas.push_back(f.AddReplica());
        }
        const auto healthy = replicas.back();
        f.Endpoints = {leader};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() != leader.Tablet
                && (LeaderBecomesReady || ev->GetRecipientRewrite() != healthy.Tablet);
        });
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY) {
                f.Endpoints = replicas;
            }
        });

        TVector<TActorId> peers;
        for (size_t i = 0; i < 3; ++i) {
            peers.push_back(f.Subscribe());
        }
        f.Runtime.WaitFor("two stalled follower handshakes", [&] { return connects.size() >= 2; }, TDuration::Seconds(2));
        if (LeaderBecomesReady) {
            f.Runtime.Send(new IEventHandle(leader.Tablet, peers.front(), new TEvents::TEvWakeup()), 0, true);
        }
        for (const auto& peer : peers) {
            const auto response = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Replica, LeaderBecomesReady ? leader.Tablet : healthy.Tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 2u);
    }

    Y_UNIT_TEST(PoolUsesLastSlotForAFollowerDuringLeaderActivation) {
        TPoolFixture f;
        f.UseResolverPriority = true;
        const auto firstStalled = f.AddReplica();
        const auto secondStalled = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return IsIn({firstStalled.Tablet, secondStalled.Tablet}, ev->GetRecipientRewrite());
        });
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two stalled handshakes", [&] { return connects.size() == 2; }, TDuration::Seconds(2));

        const auto leader = f.AddReplica(true, 0, false);
        const auto healthy = f.AddReplica();
        f.Endpoints = {leader};
        bool leaderBooting = false;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY) {
                leaderBooting = true;
                f.Endpoints = {leader, healthy};
            }
        });
        f.Runtime.WaitFor("leader to reject the handshake while booting", [&] { return leaderBooting; }, TDuration::Seconds(32));
        for (const auto& peer : {first, second}) {
            const auto response = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Replica, healthy.Tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 2u);
    }

    Y_UNIT_TEST(PoolProbesLeaderAgainWhenTheBorrowedSlotStalls) {
        TPoolFixture f;
        f.UseResolverPriority = true;
        const auto leader = f.AddReplica(true, 0, false);
        TVector<TPoolFixture::TEndpoint> replicas{leader};
        for (size_t i = 0; i < 3; ++i) {
            replicas.push_back(f.AddReplica());
        }
        f.Endpoints = {leader};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() != leader.Tablet;
        });
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::NOTREADY) {
                f.Endpoints = replicas;
            }
        });

        TVector<TActorId> peers;
        for (size_t i = 0; i < 3; ++i) {
            peers.push_back(f.Subscribe());
        }
        f.Runtime.WaitFor("stalled follower in the borrowed slot", [&] { return connects.size() == 3; }, TDuration::Seconds(2));
        f.Runtime.Send(new IEventHandle(leader.Tablet, peers.front(), new TEvents::TEvWakeup()), 0, true);
        for (const auto& peer : peers) {
            const auto response = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Replica, leader.Tablet);
        }
    }

    Y_UNIT_TEST(PoolFallsBackWhenFollowerRejectsConnections) {
        TPoolFixture f(1, 1);
        const auto follower = f.AddReplica(false, 0, false);
        const auto leader = f.AddReplica(true);
        bool rejected = false;
        const auto problems = f.Runtime.AddObserver<TEvTabletResolver::TEvTabletProblem>([&](const auto& ev) {
            if (ev->Get()->Actor == follower.Tablet) {
                rejected = true;
                f.Endpoints = {leader};
            }
        });
        const auto peer = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT(rejected);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
    }

    Y_UNIT_TEST(PoolRetriesFailedPipeWhileAnotherHandshakeIsPending) {
        TPoolFixture f;
        const auto promoted = f.AddReplica(true);
        f.Endpoints.back().Leader = false;
        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> rejectedConnect(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == promoted.Tablet;
        });
        TBlockEvents<TEvTabletPipe::TEvConnect> stalledConnect(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two handshakes", [&] { return rejectedConnect.size() == 1 && stalledConnect.size() == 1; },
            TDuration::Seconds(5));

        f.Unlink(first);
        f.Endpoints.erase(f.Endpoints.begin());
        auto endpoints = std::exchange(f.Endpoints, {});
        bool lookupFailed = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletResolver::TEvForwardResult>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status != NKikimrProto::OK) {
                UNIT_ASSERT(!lookupFailed);
                lookupFailed = true;
                f.Endpoints = std::move(endpoints);
            }
        });
        rejectedConnect.Stop().Unblock();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(second, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT(lookupFailed);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(stalledConnect.size(), 1u);
    }

    Y_UNIT_TEST(PoolDiscoversAnotherReplicaWhenLastReadyPipeDrops) {
        TPoolFixture f;
        const auto firstReplica = f.AddReplica();
        const auto first = f.Subscribe();
        const auto ready = f.Receive(first)->ClientId;

        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->ClientId, ready);
        f.Runtime.WaitFor("stalled handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(5));

        UNIT_ASSERT_VALUES_EQUAL(f.Endpoints.front().Tablet, firstReplica.Tablet);
        f.Endpoints.erase(f.Endpoints.begin());
        f.Runtime.Send(new IEventHandle(ready, first, new TEvents::TEvPoisonPill()), 0, true);
        UNIT_ASSERT(f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(first, TDuration::Seconds(2)));
        const auto next = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(next, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
    }

    Y_UNIT_TEST(PoolTriesAnotherReplicaAfterHandshakeTimeout) {
        TPoolFixture f;
        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("stalled handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(5));
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(35));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
    }

    Y_UNIT_TEST_TWIN(PoolFreesAFullPoolOfTimedOutHandshakesForAHealthyReplica, ReplicaAppearsAfterTimeout) {
        TPoolFixture f;
        const THashSet<TActorId> stalled = {
            f.AddReplica(false, 0, true, false, false).Tablet,
            f.AddReplica(false, 0, true, false, false).Tablet,
            f.AddReplica(false, 0, true, false, false).Tablet,
        };
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return stalled.contains(ev->GetRecipientRewrite());
        });
        const TActorId peers[] = {f.Subscribe(), f.Subscribe(), f.Subscribe()};
        f.Runtime.WaitFor("three stalled handshakes", [&] { return connects.size() == stalled.size(); },
            TDuration::Seconds(2));

        if (ReplicaAppearsAfterTimeout) {
            f.Runtime.SimulateSleep(TDuration::Seconds(32));
            UNIT_ASSERT_VALUES_EQUAL(connects.size(), stalled.size());
        }
        const auto healthy = f.AddReplica();
        if (ReplicaAppearsAfterTimeout) {
            const auto next = f.Subscribe();
            const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(next, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
        for (const auto& peer : peers) {
            const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(35));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), stalled.size());
    }

    Y_UNIT_TEST(PoolParksAStalledHandshakeBeforeClosingASubscribedPipe) {
        TPoolFixture f;
        f.AddReplica();
        const auto first = f.Subscribe();
        const auto serving = f.Receive(first);
        const THashSet<TActorId> stalled = {f.AddReplica().Tablet, f.AddReplica().Tablet};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return stalled.contains(ev->GetRecipientRewrite());
        });
        f.Receive(f.Subscribe());
        f.Receive(f.Subscribe());
        f.Runtime.WaitFor("two stalled handshakes", [&] { return connects.size() == stalled.size(); },
            TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::Seconds(31));

        f.Endpoints.clear();
        const auto replacement = f.AddReplica();
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> problems(f.Runtime);
        f.Send(serving->ClientId, new TEvTabletPipe::TEvClientShuttingDown(f.Tablet,
            serving->ClientId, serving->ServerId, Max<ui64>()));
        const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(f.Subscribe(),
            TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, replacement.Tablet);
        UNIT_ASSERT(problems.empty());

        f.Send(first, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(first)->ClientId, serving->ClientId);
    }

    Y_UNIT_TEST(PoolReissuesDiscoveryThatStartedBeforeHandshakeTimeout) {
        TPoolFixture f;
        const auto stalled = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        const auto first = f.Subscribe();
        f.Runtime.WaitFor("stalled handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(5));

        TBlockEvents<TEvTabletResolver::TEvForwardResult> replies(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == f.Cache;
        });
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("lookup before timeout", [&] { return replies.size() == 1; }, TDuration::Seconds(5));
        const auto healthy = f.AddReplica();
        f.Runtime.WaitFor("lookup after timeout", [&] { return replies.size() == 2; }, TDuration::Seconds(35));
        replies.Stop().Unblock();

        for (const auto& peer : {first, second}) {
            auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
    }

    Y_UNIT_TEST(PoolSkipsStalledBackgroundReplacement) {
        TPoolFixture f;
        const auto leader = f.AddReplica(true);
        const auto peer = f.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->Replica, leader.Tablet);

        f.Endpoints.clear();
        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stalled.Tablet;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(peer)->Replica, leader.Tablet);
        f.Runtime.WaitFor("background handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(5));

        bool connected = false;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            connected |= ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK
                && !ev->Get()->Leader;
        });
        f.Runtime.WaitFor("replacement after handshake timeout", [&] { return connected; }, TDuration::Seconds(35));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
    }

    Y_UNIT_TEST(PoolKeepsFinalDiscoveryInFlightWhenAnotherHandshakeFails) {
        TPoolFixture f(1, 1);
        for (size_t i = 0; i < 2; ++i) {
            f.AddReplica(true);
            f.Endpoints.back().Leader = false;
        }
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two handshakes", [&] { return connects.size() == 2; }, TDuration::Seconds(5));

        f.Endpoints.clear();
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletResolver::TEvForwardResult> resolved(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == f.Cache;
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> deliveryProblems(f.Runtime);
        connects.Unblock(1);
        f.Runtime.WaitFor("last permitted discovery reply", [&] { return resolved.size() == 1; }, TDuration::Seconds(5));
        connects.Stop().Unblock();
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(deliveryProblems.empty());

        resolved.Stop().Unblock();
        for (const auto& peer : {first, second}) {
            auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
    }

    Y_UNIT_TEST(PoolWaitsForOutstandingHandshakeAfterRetryBudgetIsExhausted) {
        TPoolFixture f;
        const auto promoted = f.AddReplica(true);
        f.Endpoints.back().Leader = false;
        const auto healthy = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> rejectedConnect(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == promoted.Tablet;
        });
        TBlockEvents<TEvTabletPipe::TEvConnect> delayedConnect(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == healthy.Tablet;
        });
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two handshakes", [&] { return rejectedConnect.size() == 1 && delayedConnect.size() == 1; },
            TDuration::Seconds(5));

        size_t failedAttempts = 0;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            failedAttempts += ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status != NKikimrProto::OK;
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> deliveryProblems(f.Runtime);
        const size_t retryLimit = TPipePerNodeCacheConfig::DefaultPipeConfig().RetryPolicy.RetryLimitCount;
        for (size_t i = 0; i <= retryLimit; ++i) {
            f.Runtime.WaitFor("retry connection", [&] { return rejectedConnect.size() == 1; }, TDuration::Seconds(5));
            rejectedConnect.Unblock(1);
        }
        f.Runtime.WaitFor("last failed attempt", [&] { return failedAttempts == 1 + retryLimit; }, TDuration::Seconds(5));
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(deliveryProblems.empty());
        UNIT_ASSERT_VALUES_EQUAL(delayedConnect.size(), 1u);
        delayedConnect.Stop().Unblock();
        for (const auto& peer : {first, second}) {
            auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
    }

    Y_UNIT_TEST(PoolReconnectsToSameReplicaWithAnOlderPipeStillSubscribed) {
        TPoolFixture f;
        const auto replica = f.AddReplica();
        const auto first = f.Subscribe();
        const auto oldClient = f.Receive(first)->ClientId;

        f.Send(first, new TEvPipeCache::TEvForcePipeReconnect(f.Tablet));
        const auto second = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(second, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, replica.Tablet);
        UNIT_ASSERT_UNEQUAL(reply->Get()->ClientId, oldClient);

        f.Send(first, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet,
            {.AutoConnect = false, .Subscribe = false}));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(first)->ClientId, oldClient);
    }

    Y_UNIT_TEST(PoolReclaimsOneSlotWhenAllPipesAreShuttingDown) {
        TPoolFixture f;
        for (size_t i = 0; i < 3; ++i) {
            f.AddReplica();
        }
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        TVector<TActorId> peers;
        for (size_t i = 0; i < 6; ++i) {
            peers.push_back(f.Subscribe());
        }
        f.Runtime.WaitFor("three handshakes", [&] { return connects.size() == 3; }, TDuration::Seconds(5));
        size_t established = 0;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            established += ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK;
        });
        connects.Stop().Unblock();
        f.Runtime.WaitFor("three ready pipes", [&] { return established == 3; }, TDuration::Seconds(5));
        THashMap<TActorId, TActorId> servers;
        for (const auto& peer : peers) {
            const auto response = f.Receive(peer);
            servers.emplace(response->ServerId, response->Replica);
        }
        for (size_t i = 0; i < 3 && servers.size() < 3; ++i) {
            const auto response = f.Receive(f.Subscribe());
            servers.emplace(response->ServerId, response->Replica);
        }
        UNIT_ASSERT_VALUES_EQUAL(servers.size(), 3u);

        f.Endpoints.clear();
        const auto replacement = f.AddReplica();
        size_t shutdowns = 0;
        size_t disconnected = 0;
        const auto shuttingDown = f.Runtime.AddObserver<TEvTabletPipe::TEvClientShuttingDown>([&](const auto& ev) {
            shutdowns += servers.contains(ev->Get()->ServerId);
        });
        const auto destroyed = f.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](const auto& ev) {
            disconnected += servers.contains(ev->Get()->ServerId);
        });
        for (const auto& [server, replica] : servers) {
            f.Runtime.Send(new IEventHandle(server, replica, new TEvTabletPipe::TEvShutdown()), 0, true);
        }
        f.Runtime.WaitFor("old pipes to stop accepting work", [&] { return shutdowns == 3; }, TDuration::Seconds(5));
        const auto peer = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, replacement.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(disconnected, 1u);
    }

    Y_UNIT_TEST(PoolReclaimsDrainingSlotWhileOtherPipesConnect) {
        TPoolFixture f;
        const auto original = f.AddReplica();
        const auto originalPeer = f.Subscribe();
        const auto response = f.Receive(originalPeer);
        const auto firstStalled = f.AddReplica();
        const auto secondStalled = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return IsIn({firstStalled.Tablet, secondStalled.Tablet}, ev->GetRecipientRewrite());
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        f.Receive(f.Subscribe());
        f.Receive(f.Subscribe());
        f.Runtime.WaitFor("two stalled handshakes", [&] { return connects.size() == 2; }, TDuration::Seconds(2));

        const auto healthy = f.AddReplica();
        f.Endpoints = {firstStalled, secondStalled, healthy};
        bool shuttingDown = false;
        const auto shutdowns = f.Runtime.AddObserver<TEvTabletPipe::TEvClientShuttingDown>([&](const auto& ev) {
            shuttingDown |= ev->Get()->ClientId == response->ClientId;
        });
        f.Runtime.Send(new IEventHandle(response->ServerId, original.Tablet, new TEvTabletPipe::TEvShutdown()), 0, true);
        f.Runtime.WaitFor("last ready pipe to shut down", [&] { return shuttingDown; }, TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        const auto peer = f.Subscribe();
        const auto result = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Replica, healthy.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 2u);
    }

    Y_UNIT_TEST(PoolRefreshesAfterServingOneShotRequestFromOlderPipe) {
        TPoolFixture f;
        f.AddReplica();
        const auto sender = f.Runtime.AllocateEdgeActor();
        auto getNode = [&] {
            f.Send(sender, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
            const auto response = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(sender, TDuration::Seconds(2));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->NodeId, f.Runtime.GetNodeId());
        };
        getNode();

        f.Endpoints.clear();
        const auto replacement = f.AddReplica();
        bool connected = false;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            connected |= ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        getNode();
        f.Runtime.WaitFor("replacement connection", [&] { return connected; }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(f.Subscribe())->Replica, replacement.Tablet);
    }

    Y_UNIT_TEST(PoolReactivatesRetiredReplicaAfterReplacementDisconnects) {
        TPoolFixture f;
        const auto first = f.AddReplica();
        const auto initialPeer = f.Subscribe();
        const auto originalClient = f.Receive(initialPeer)->ClientId;
        f.Unlink(initialPeer);
        const auto firstPeer = f.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(firstPeer)->ClientId, originalClient);

        f.Endpoints.clear();
        const auto replacement = f.AddReplica();
        TActorId replacementClient;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            const auto* msg = ev->Get();
            if (ev->GetRecipientRewrite() == f.Cache && msg->ClientId != originalClient && msg->Status == NKikimrProto::OK) {
                replacementClient = msg->ClientId;
            }
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        const auto refreshPeer = f.Subscribe();
        f.Receive(refreshPeer);
        f.Runtime.WaitFor("replacement connection", [&] { return bool(replacementClient); }, TDuration::Seconds(5));
        f.Unlink(refreshPeer);
        const auto replacementPeer = f.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(replacementPeer)->Replica, replacement.Tablet);
        // Consume the original idle timer while this pipe is retired.
        f.Runtime.SimulateSleep(TDuration::Seconds(11));

        f.Endpoints = {first};
        f.Runtime.Send(new IEventHandle(replacementClient, replacementPeer, new TEvents::TEvPoisonPill()), 0, true);
        UNIT_ASSERT(f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvDeliveryProblem>(replacementPeer, TDuration::Seconds(2)));
        const auto nextPeer = f.Subscribe();
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(nextPeer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->ClientId, originalClient);

        bool expired = false;
        const auto disconnects = f.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](const auto& ev) {
            expired |= ev->Get()->ClientId == originalClient;
        });
        f.Unlink(firstPeer);
        f.Unlink(nextPeer);
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT(expired);
    }

    Y_UNIT_TEST(PoolMovesFreshSubscriptionOffShuttingDownPipe) {
        TPoolFixture f;
        const auto first = f.AddReplica();
        const auto peer = f.Subscribe();
        const auto original = f.Receive(peer);

        const auto second = f.AddReplica();
        bool connected = false;
        bool shuttingDown = false;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->ClientId != original->ClientId) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
                connected = true;
            }
        });
        const auto shutdowns = f.Runtime.AddObserver<TEvTabletPipe::TEvClientShuttingDown>([&](const auto& ev) {
            if (ev->Get()->ClientId == original->ClientId) {
                shuttingDown = true;
            }
        });
        f.Receive(f.Subscribe());
        f.Runtime.WaitFor("second follower to connect", [&] { return connected; }, TDuration::Seconds(5));

        f.Endpoints.erase(f.Endpoints.begin());
        UNIT_ASSERT_VALUES_EQUAL(original->Replica, first.Tablet);
        f.Runtime.Send(new IEventHandle(original->ServerId, first.Tablet, new TEvTabletPipe::TEvShutdown()), 0, true);
        f.Runtime.WaitFor("first pipe to shut down", [&] { return shuttingDown; }, TDuration::Seconds(5));

        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet));
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, second.Tablet);
    }

    Y_UNIT_TEST(PoolMovesFreshSubscriptionOffRetiredReplicaAfterRefresh) {
        TPoolFixture f;
        f.AddReplica();
        const auto peer = f.Subscribe();
        const auto original = f.Receive(peer)->ClientId;
        f.Endpoints.clear();
        const auto preferred = f.AddReplica();
        bool connected = false;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            connected |= ev->GetRecipientRewrite() == f.Cache && ev->Get()->ClientId != original
                && ev->Get()->Status == NKikimrProto::OK;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(3));
        f.Receive(f.Subscribe());
        f.Runtime.WaitFor("replacement connection", [&] { return connected; }, TDuration::Seconds(5));

        f.Send(peer, new TEvPipeCache::TEvForward(new TEvCustomTablet::TEvHelloRequest, f.Tablet));
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, preferred.Tablet);
    }

    Y_UNIT_TEST_TWIN(PoolReportsResolvedEpochWhenRemoteNodeDisconnects, RefreshRoute) {
        TPoolFixture f(2);
        const auto remote = f.AddReplica(false, 1);
        const auto peer = f.Runtime.AllocateEdgeActor();
        TActorId client;
        std::optional<ui64> reportedEpoch;
        const auto connections = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == f.Cache && ev->Get()->Status == NKikimrProto::OK) {
                client = ev->Get()->ClientId;
            }
        });
        const auto problems = f.Runtime.AddObserver<TEvTabletResolver::TEvNodeProblem>([&](const auto& ev) {
            if (client && ev->Sender == client && ev->Get()->NodeId == remote.Tablet.NodeId()) {
                reportedEpoch = ev->Get()->CacheEpoch;
            }
        });
        size_t tabletProblems = 0;
        const auto tabletFailures = f.Runtime.AddObserver<TEvTabletResolver::TEvTabletProblem>([&](const auto& ev) {
            tabletProblems += ev->Get()->Actor == remote.Tablet;
        });
        f.Send(peer, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
        const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->NodeId, remote.Tablet.NodeId());
        UNIT_ASSERT(client);
        if (RefreshRoute) {
            const auto originalClient = client;
            bool refreshed = false;
            ++f.CacheEpoch;
            const auto epochs = f.Runtime.AddObserver<TEvTabletResolver::TEvForwardResult>([&](const auto& ev) {
                if (ev->GetRecipientRewrite() == f.Cache) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->CacheEpoch, f.CacheEpoch);
                    refreshed = true;
                }
            });
            f.Runtime.SimulateSleep(TDuration::Seconds(3));
            f.Send(peer, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
            UNIT_ASSERT(f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(peer, TDuration::Seconds(2)));
            f.Runtime.WaitFor("refreshed resolver epoch", [&] { return refreshed; }, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(client, originalClient);
        }
        f.Runtime.Send(new IEventHandle(f.Runtime.GetInterconnectProxy(0, 1), TActorId(),
            new TEvInterconnect::TEvDisconnect()), 0, true);
        f.Runtime.WaitFor("pipe to report remote node failure", [&] { return reportedEpoch.has_value(); }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(*reportedEpoch, TPoolFixture::ResolveEpoch);
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(tabletProblems, 0u);
        if (RefreshRoute) {
            f.AddReplica();
            f.Send(peer, new TEvPipeCache::TEvGetTabletNode(f.Tablet));
            const auto replacement = f.Runtime.GrabEdgeEventRethrow<TEvPipeCache::TEvGetTabletNodeResult>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(replacement);
            UNIT_ASSERT_VALUES_EQUAL(replacement->Get()->NodeId, f.Runtime.GetNodeId());
        }
    }

    Y_UNIT_TEST(PoolKeepsTheEpochOfAConnectingRemoteSession) {
        TPoolFixture f(2);
        const auto remote = f.AddReplica(false, 1);
        TBlockEvents<TEvInterconnect::TEvNodeConnected> connects(f.Runtime, [&](const auto& ev) {
            return ev->Get()->NodeId == remote.Tablet.NodeId();
        });
        const auto pingReplica = [&] {
            const auto peer = f.Runtime.AllocateEdgeActor();
            f.Send(peer, new TEvPipeCache::TEvForward(new TEvTablet::TEvPing(f.Tablet, 0), f.Tablet));
            return peer;
        };
        const auto first = pingReplica();
        f.Runtime.WaitFor("initial remote interconnect session", [&] { return !connects.empty(); }, TDuration::Seconds(2));
        const auto client = connects.front()->GetRecipientRewrite();

        ++f.CacheEpoch;
        bool refreshed = false;
        const auto epochs = f.Runtime.AddObserver<TEvTabletResolver::TEvForwardResult>([&](const auto& ev) {
            refreshed |= ev->GetRecipientRewrite() == f.Cache && ev->Get()->CacheEpoch == f.CacheEpoch;
        });
        const auto second = pingReplica();
        f.Runtime.WaitFor("new resolver epoch while the session connects", [&] { return refreshed; }, TDuration::Seconds(2));
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        connects.Stop().Unblock();
        for (const auto& peer : {first, second}) {
            const auto response = f.Runtime.GrabEdgeEventRethrow<TEvTablet::TEvPong>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Sender, remote.Tablet);
        }

        std::optional<ui64> reportedEpoch;
        const auto problems = f.Runtime.AddObserver<TEvTabletResolver::TEvNodeProblem>([&](const auto& ev) {
            if (ev->Sender == client && ev->Get()->NodeId == remote.Tablet.NodeId()) {
                reportedEpoch = ev->Get()->CacheEpoch;
            }
        });
        f.Runtime.Send(new IEventHandle(f.Runtime.GetInterconnectProxy(0, 1), TActorId(),
            new TEvInterconnect::TEvDisconnect()), 0, true);
        f.Runtime.WaitFor("failure of the original session", [&] { return reportedEpoch.has_value(); }, TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(*reportedEpoch, TPoolFixture::ResolveEpoch);
    }

    Y_UNIT_TEST(PoolExpiresUnusedConnectingPipeAfterAnotherPipeDrainsQueue) {
        TPoolFixture f;
        f.AddReplica();
        f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two connecting pipes", [&] { return connects.size() == 2; }, TDuration::Seconds(5));
        const auto unused = connects.back()->Sender;
        connects.Unblock(1);
        const auto active = f.Receive(first)->ClientId;
        UNIT_ASSERT_VALUES_EQUAL(f.Receive(second)->ClientId, active);
        UNIT_ASSERT_UNEQUAL(active, unused);

        bool closed = false;
        const auto destroyed = f.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](const auto& ev) {
            closed |= ev->Get()->ClientId == unused;
        });
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT(!closed);
        connects.Stop().Unblock();
        f.Runtime.WaitFor("idle handshake to close on completion", [&] { return closed; }, TDuration::Seconds(2));
    }

    Y_UNIT_TEST(PoolExpiresConnectingPipeAfterUnlink) {
        TPoolFixture f;
        const auto replica = f.AddReplica();
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == replica.Tablet;
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("connection attempt", [&] { return !connects.empty(); }, TDuration::Seconds(5));
        const auto expiredClient = connects.front()->Sender;

        bool closed = false;
        const auto destroyed = f.Runtime.AddObserver<TEvTabletPipe::TEvServerDestroyed>([&](const auto& ev) {
            closed |= ev->Get()->ClientId == expiredClient;
        });
        f.Unlink(peer);
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        const auto replacement = f.AddReplica();
        const auto nextPeer = f.Subscribe();
        const auto reply = f.Receive(nextPeer);
        UNIT_ASSERT_VALUES_EQUAL(reply->Replica, replacement.Tablet);
        UNIT_ASSERT_UNEQUAL(reply->ClientId, expiredClient);
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);

        connects.Stop().Unblock();
        f.Runtime.WaitFor("abandoned server handshake to close", [&] { return closed; }, TDuration::Seconds(2));
    }

    Y_UNIT_TEST_TWIN(PoolExpiresAnUnansweredAbandonedHandshake, ReportsState) {
        TPoolFixture f;
        f.AddReplica(false, 0, true, false, ReportsState);
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("connection attempt", [&] { return connects.size() == 1; }, TDuration::Seconds(5));
        const auto abandoned = connects.front()->Sender;

        bool failed = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            failed |= ev->Get()->ClientId == abandoned && ev->Get()->Status != NKikimrProto::OK;
        });
        f.Unlink(peer);
        f.Runtime.SimulateSleep(TDuration::Seconds(11));
        UNIT_ASSERT(!failed);
        if (!ReportsState) {
            f.Runtime.SimulateSleep(TDuration::Seconds(35));
            UNIT_ASSERT(!failed);
        }
        f.Runtime.WaitFor("unanswered handshake to expire", [&] { return failed; }, TDuration::Minutes(3));
    }

    Y_UNIT_TEST(PoolExpiresAnAbandonedHandshakeWithABootingReplicaAfterUnlink) {
        TPoolFixture f;
        const auto leader = f.AddReplica(true, 0, false, true);
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime);
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("connection attempt", [&] { return connects.size() == 1; }, TDuration::Seconds(5));
        const auto abandoned = connects.front()->Sender;

        bool failed = false;
        size_t bootingReplies = 0;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            failed |= ev->Get()->ClientId == abandoned && ev->Get()->Status != NKikimrProto::OK;
        });
        const auto updates = f.Runtime.AddObserver<TEvTablet::TEvTabletStateUpdate>([&](const auto& ev) {
            using TState = NKikimrTabletBase::TEvTabletStateUpdate;
            bootingReplies += ev->Sender == leader.Tablet && ev->Get()->Record.GetState() == TState::StateBooting;
        });
        f.Unlink(peer);
        f.Runtime.WaitFor("idle handshake to expire", [&] { return failed; }, TDuration::Minutes(4));
        UNIT_ASSERT(bootingReplies > 1);
    }

    Y_UNIT_TEST_TWIN(PoolWaitsForActivationBeforeReplacingAnAbandonedLegacyHandshake, SupportsStateWatch) {
        TPoolFixture f(1, 1);
        const auto leader = f.AddReplica(true, 0, false, true, SupportsStateWatch);
        size_t attempts = 0;
        const auto connects = f.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](const auto& ev) {
            attempts += ev->GetRecipientRewrite() == leader.Tablet;
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("legacy pending server", [&] { return attempts == 1; }, TDuration::Seconds(2));
        f.Unlink(peer);
        f.Runtime.SimulateSleep(TDuration::Seconds(45));

        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> deliveryProblems(f.Runtime);
        const auto next = f.Subscribe();
        f.Runtime.SimulateSleep(TDuration::Seconds(SupportsStateWatch ? 35 : 2));
        UNIT_ASSERT(deliveryProblems.empty());
        UNIT_ASSERT_VALUES_EQUAL(attempts, 1u);

        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        const auto response = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(next, TDuration::Seconds(2));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Replica, leader.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2u);
    }

    Y_UNIT_TEST(PoolRepeatsAbandonedStateWatchWhenReadsAreWaiting) {
        TPoolFixture f;
        const auto leader = f.AddReplica(true, 0, false, true);
        size_t attempts = 0;
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == leader.Tablet && ++attempts == 1;
        });
        size_t watches = 0;
        const auto tabletWatches = f.Runtime.AddObserver<TEvTablet::TEvTabletStateSubscribe>([&](auto& ev) {
            if (ev->Sender == f.Cache && ev->GetRecipientRewrite() == leader.Tablet && ++watches == 1) {
                ev.Reset();
            }
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("initial legacy handshake", [&] { return attempts == 1; }, TDuration::Seconds(2));
        f.Unlink(peer);
        f.Runtime.WaitFor("first state watch to be lost", [&] { return watches == 1; }, TDuration::Seconds(42));

        f.Runtime.Send(new IEventHandle(leader.Tablet, peer, new TEvents::TEvWakeup()), 0, true);
        const auto next = f.Subscribe();
        const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(next, TDuration::Seconds(3));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2u);
        UNIT_ASSERT(watches >= 2);
    }

    Y_UNIT_TEST_TWIN(PoolReopensRouteAfterAnAbandonedHandshakeStalls, OriginalFails) {
        TPoolFixture f;
        const auto leader = f.AddReplica(true, 0, true, true, false);
        size_t attempts = 0;
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == leader.Tablet && ++attempts == 1;
        });
        bool watching = false;
        const auto tabletWatches = f.Runtime.AddObserver<TEvTablet::TEvTabletStateSubscribe>([&](const auto& ev) {
            watching |= ev->Sender == f.Cache && ev->GetRecipientRewrite() == leader.Tablet;
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("first handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(2));
        const auto abandoned = connects.front()->Sender;
        f.Unlink(peer);
        f.Runtime.WaitFor("abandoned handshake watch", [&] { return watching; }, TDuration::Seconds(42));

        bool failed = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            failed |= ev->Get()->ClientId == abandoned && ev->Get()->Status != NKikimrProto::OK;
        });
        if (OriginalFails) {
            f.Runtime.Send(new IEventHandle(abandoned, peer, new TEvents::TEvPoisonPill()), 0, true);
            f.Runtime.WaitFor("abandoned handshake to fail", [&] { return failed; }, TDuration::Seconds(2));
        }
        const auto next = f.Subscribe();
        const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(next,
            TDuration::Seconds(OriginalFails ? 2 : 32));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2u);
        UNIT_ASSERT_VALUES_EQUAL(failed, OriginalFails);
    }

    Y_UNIT_TEST(PoolClosesConnectingNodeWithoutWaitingForATabletHandshake) {
        TPoolFixture f(2);
        const auto remote = f.AddReplica(false, 1);
        TBlockEvents<TEvInterconnect::TEvNodeConnected> connects(f.Runtime, [&](const auto& ev) {
            return ev->Get()->NodeId == remote.Tablet.NodeId();
        });
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("node connection", [&] { return connects.size() == 1; }, TDuration::Seconds(5));
        const auto abandoned = connects.front()->GetRecipientRewrite();
        bool failed = false;
        const auto failures = f.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& ev) {
            failed |= ev->Get()->ClientId == abandoned && ev->Get()->Status != NKikimrProto::OK;
        });

        f.Unlink(peer);
        f.Runtime.WaitFor("idle node connect to close", [&] { return failed; }, TDuration::Seconds(12));
    }

    Y_UNIT_TEST_TWIN(PoolKeepsRetryWhenTheOnlyReplicaIsClosingAnOldHandshake, AlternativeReady) {
        TPoolFixture f(1, 1);
        const auto replica = f.AddReplica(false, 0, true, false, !AlternativeReady);
        bool blockConnect = true;
        size_t attempts = 0;
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto&) {
            ++attempts;
            return blockConnect && (AlternativeReady || attempts == 1);
        });
        TBlockEvents<TEvPipeCache::TEvDeliveryProblem> deliveryProblems(f.Runtime);
        const auto peer = f.Subscribe();
        f.Runtime.WaitFor("stalled handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(5));

        f.Runtime.SimulateSleep(TDuration::Seconds(31));
        UNIT_ASSERT(deliveryProblems.empty());
        blockConnect = false;
        if (AlternativeReady) {
            const auto alternative = f.AddReplica();
            const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, alternative.Tablet);
            UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
            UNIT_ASSERT(deliveryProblems.empty());
            return;
        }
        auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(peer, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, replica.Tablet);
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2u);
        UNIT_ASSERT(deliveryProblems.empty());
    }

    Y_UNIT_TEST(PoolFillsUnmetTargetWhenAClosingHandshakeFreesItsSlot) {
        TPoolFixture f;
        const auto firstOld = f.AddReplica();
        const auto secondOld = f.AddReplica();
        f.Endpoints.clear();
        const auto stalled = f.AddReplica();
        const auto healthy = f.AddReplica();
        f.Endpoints = {firstOld, secondOld};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() != healthy.Tablet;
        });
        const auto first = f.Subscribe();
        const auto second = f.Subscribe();
        f.Runtime.WaitFor("two old handshakes", [&] { return connects.size() == 2; }, TDuration::Seconds(2));

        f.Endpoints = {stalled, healthy};
        const auto third = f.Subscribe();
        f.Runtime.WaitFor("replacement handshake", [&] { return connects.size() == 3; }, TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(connects.back()->GetRecipientRewrite(), stalled.Tablet);
        connects.Unblock(1);
        for (const auto& subscriber : {first, second, third}) {
            const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(subscriber, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, healthy.Tablet);
        }
    }

    Y_UNIT_TEST(PoolTriesLeaderWhenTheOnlyFollowerIsClosing) {
        TPoolFixture f;
        f.UseResolverPriority = true;
        const auto oldFollower = f.AddReplica();
        const auto rejectingFollower = f.AddReplica(false, 0, false);
        const auto leader = f.AddReplica(true);
        f.Endpoints = {oldFollower};
        TBlockEvents<TEvTabletPipe::TEvConnect> connects(f.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == oldFollower.Tablet;
        });
        const auto first = f.Subscribe();
        f.Runtime.WaitFor("old follower handshake", [&] { return connects.size() == 1; }, TDuration::Seconds(2));

        const auto failures = f.Runtime.AddObserver<TEvTabletResolver::TEvTabletProblem>([&](const auto& ev) {
            if (ev->Get()->Actor == rejectingFollower.Tablet) {
                f.Endpoints = {oldFollower, leader};
            }
        });
        f.Endpoints = {rejectingFollower};
        const auto second = f.Subscribe();
        for (const auto& subscriber : {first, second}) {
            const auto reply = f.Runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(subscriber, TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Replica, leader.Tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(connects.size(), 1u);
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
        TActorId replica;
        {
            runtime.Send(new IEventHandle(cacheActor, sender, new TEvPipeCache::TEvForward(
                new TEvCustomTablet::TEvHelloRequest,
                TTestTxConfig::TxTablet0, {
                    .Subscribe = true,
                    .SubscribeCookie = 1,
                })), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvCustomTablet::TEvHelloResponse>(sender);
            client1 = ev->Get()->ClientId;
            replica = ev->Get()->Replica;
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
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->TabletActor, replica);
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
