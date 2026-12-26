#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/protos/services_common.pb.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/tx/tx.h>
#include <library/cpp/testing/unittest/registar.h>
#include <deque>
#include <set>

#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr {
    struct TEvProducerTablet {
        enum EEv {
            EvConnect = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvSend,
            EvSendLocalEvent,
            EvEnd
        };

        static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

        struct TEvConnect : public TEventLocal<TEvConnect, EvConnect> {
            TEvConnect(bool useBadTabletId = false, bool connectToUserTablet = true, bool withRetryPolicy = false)
                : UseBadTabletId(useBadTabletId)
                , ConnectToUserTablet(connectToUserTablet)
                , WithRetryPolicy(withRetryPolicy)
            {
            }

            const bool UseBadTabletId;
            const bool ConnectToUserTablet;
            const bool WithRetryPolicy;
        };

        struct TEvSend : public TEventLocal<TEvSend, EvSend> {
            TEvSend(bool useShutdown = false)
                : UseShutdown(useShutdown)
            {
            }

            const bool UseShutdown;
        };

        struct TEvSendLocalEvent : public TEventLocal<TEvSendLocalEvent, EvSendLocalEvent> {};
    };

    struct TEvConsumerTablet {
        enum EEv {
            EvConnect = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvReject,
            EvEnd
        };

        static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

        struct TEvReject : public TEventLocal<TEvReject, EvReject> {};
    };

    class TProducerTablet : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TProducerTablet>>, public NTabletFlatExecutor::TTabletExecutedFlat {
    public:
        TProducerTablet(const TActorId &tablet, TTabletStorageInfo *info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
            , HasData(false)
            , IsOpened(false)
            , IsShutdown(false)
        {
            Config.ConnectToUserTablet = true;
        }

    private:
        using IActor::Send; // name is used by IActor API

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
                HFunc(TEvProducerTablet::TEvConnect, Handle);
                HFunc(TEvProducerTablet::TEvSend, Handle);
                HFunc(TEvProducerTablet::TEvSendLocalEvent, Handle);
                HFunc(TEvTabletPipe::TEvClientConnected, Handle);
                HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
                HFunc(TEvents::TEvPong, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

        void Handle(TEvProducerTablet::TEvConnect::TPtr &ev, const TActorContext &ctx) {
            Cout << "Connect to another tablet\n";

            IsOpened = false;
            if (!!ClientId) {
                NTabletPipe::CloseClient(ctx, ClientId);
            }

            Config.ConnectToUserTablet = ev->Get()->ConnectToUserTablet;
            if (ev->Get()->WithRetryPolicy) {
                Config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
            }

            auto client = NTabletPipe::CreateClient(ctx.SelfID, ev->Get()->UseBadTabletId ?
                TTestTxConfig::TxTablet2 : TTestTxConfig::TxTablet1, Config);
            ClientId = ctx.Register(client, TMailboxType::Simple, Max<ui32>());
        }

        void Handle(TEvProducerTablet::TEvSend::TPtr &ev, const TActorContext &ctx) {
            if (!ClientId)
                return;

            HasData = true;
            Send(ctx);
            if (ev->Get()->UseShutdown) {
                HasData = false;
                IsShutdown = true;
                NTabletPipe::ShutdownClient(ctx, ClientId);
            }
        }

        void Handle(TEvProducerTablet::TEvSendLocalEvent::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            if (!ClientId)
                return;

            // Push a local (non-serializable) event into the pipe. When the pipe server lives on
            // another node this used to crash the whole node during remote push serialization.
            NTabletPipe::SendData(ctx, ClientId, new TEvTabletPipe::TEvClientConnected(
                TabletID(), NKikimrProto::OK, ctx.SelfID, TActorId(), true, false, 0));
        }

        void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ctx);
            Cout << "Open " << ((ev->Get()->Status == NKikimrProto::OK) ? "ok" : "ERROR") << "\n";
            if (ev->Get()->Status == NKikimrProto::OK) {
                IsOpened = true;
                if (HasData) {
                    Cout << "Send data again\n";
                    Send(ctx);
                }
            } else if (ClientId == ev->Get()->ClientId) {
                ClientId = TActorId();
            }
        }

        void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
            Cout << "Pipe reset on client\n";
            if (IsOpened && ClientId == ev->Get()->ClientId && !IsShutdown) {
                Cout << "Recreate client\n";
                auto client = NTabletPipe::CreateClient(ctx.SelfID, TTestTxConfig::TxTablet1, Config);
                ClientId = ctx.Register(client);
            }
        }

        void Handle(TEvents::TEvPong::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);
            Cout << "Got pong\n";
        }

        void Send(const TActorContext& ctx) {
            Cout << "Send data to another tablet\n";
            NTabletPipe::SendData(ctx, ClientId, new TEvents::TEvPing());
        }

        void OnDetach(const TActorContext &ctx) override {
            Cout << "Producer dead\n";
            NTabletPipe::CloseClient(ctx, ClientId);
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) override {
            Y_UNUSED(ev);
            Cout << "Producer dead\n";
            NTabletPipe::CloseClient(ctx, ClientId);
            return Die(ctx);
        }

        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext &ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
            Cout << "Producer loaded\n";
        }

    private:
        TActorId ClientId;
        bool HasData;
        bool IsOpened;
        bool IsShutdown;
        NTabletPipe::TClientConfig Config;
    };

    struct TEvPrivate {
        enum EEv {
            EvGetServerPipeInfo = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvServerPipeInfo,

            EvEnd
        };

        struct TEvGetServerPipeInfo : public TEventLocal<TEvGetServerPipeInfo, EvGetServerPipeInfo> {
        };

        struct TEvServerPipeInfo : public TEventLocal<TEvServerPipeInfo, EvServerPipeInfo> {
            TEvServerPipeInfo(ui32 opened, ui32 closed)
                : ServerPipesOpened(opened)
                , ServerPipesClosed(closed)
            {}

            ui32 ServerPipesOpened;
            ui32 ServerPipesClosed;
        };
    };

    class TConsumerTablet : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TConsumerTablet>>, public NTabletFlatExecutor::TTabletExecutedFlat {
    public:
        TConsumerTablet(const TActorId &tablet, TTabletStorageInfo *info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
            , PipeConnectAcceptor(NTabletPipe::CreateConnectAcceptor(TabletID()))
            , RejectAll(false)
            , ServerPipesOpened(0)
            , ServerPipesClosed(0)
        {
        }

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            Cout << "Consumer loaded\n";
            SignalTabletActive(ctx);
            PipeConnectAcceptor->Activate(SelfId(), SelfId());
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
                HFunc(TEvTabletPipe::TEvConnect, Handle);
                HFunc(TEvTabletPipe::TEvServerConnected, Handle);
                HFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                HFunc(TEvTabletPipe::TEvServerDestroyed, Handle);
                HFunc(TEvents::TEvPing, Handle);
                HFunc(TEvConsumerTablet::TEvReject, Handle);
                HFunc(TEvPrivate::TEvGetServerPipeInfo, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

        void Handle(TEvTabletPipe::TEvConnect::TPtr &ev, const TActorContext &) {
            Cout << "Get connect request from another tablet\n";
            if (RejectAll) {
                PipeConnectAcceptor->Reject(ev, SelfId(), NKikimrProto::BLOCKED);
            } else {
                LastServerId = PipeConnectAcceptor->Accept(ev, SelfId(), SelfId());
            }
        }

        void HandleQueued(TEvTabletPipe::TEvConnect::TPtr &ev, const TActorContext &) {
            Cout << "Enqueue connect request from another tablet\n";
            if (RejectAll) {
                PipeConnectAcceptor->Reject(ev, SelfId(), NKikimrProto::BLOCKED);
            } else {
                LastServerId = PipeConnectAcceptor->Enqueue(ev, SelfId());
            }
        }

        void Handle(TEvents::TEvPing::TPtr &ev, const TActorContext &ctx) {
            Cout << "Got ping\n";
            UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), ctx.SelfID);
            UNIT_ASSERT_VALUES_EQUAL(ev->Recipient, LastServerId);
            ctx.Send(ev->Sender, new TEvents::TEvPong());
        }

        void Handle(TEvTabletPipe::TEvServerConnected::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);
            Cout << "Server pipe is opened\n";
            ++ServerPipesOpened;
        }

        void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);
            Cout << "Pipe reset on server\n";
            ++ServerPipesClosed;
        }

        void Handle(TEvTabletPipe::TEvServerDestroyed::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ctx);
            PipeConnectAcceptor->Erase(ev);
            Cout << "Cleanup of pipe reset on server\n";
        }

        void Handle(TEvConsumerTablet::TEvReject::TPtr &ev, const TActorContext &) {
            Y_UNUSED(ev);
            Cout << "Drop & reject all connects\n";
            PipeConnectAcceptor->Detach(SelfId());
            RejectAll = true;
        }

        void Handle(TEvPrivate::TEvGetServerPipeInfo::TPtr &ev, const TActorContext &ctx) {
            Cout << "Server pipes opened: " << ServerPipesOpened << ", closed: " << ServerPipesClosed << "\n";
            ctx.Send(ev->Sender, NActors::NewEvent<TEvPrivate::TEvServerPipeInfo>(ServerPipesOpened, ServerPipesClosed));
        }

        void OnDetach(const TActorContext &ctx) override {
            Cout << "Consumer dead\n";
            PipeConnectAcceptor->Detach(SelfId());
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) override {
            Cout << "Consumer dead\n";
            Y_UNUSED(ev);
            PipeConnectAcceptor->Detach(SelfId());
            return Die(ctx);
        }

        void Enqueue(STFUNC_SIG) override {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTabletPipe::TEvConnect, HandleQueued);
            }
        }

        THolder<NTabletPipe::IConnectAcceptor> PipeConnectAcceptor;
        bool RejectAll;
        TActorId LastServerId;
        ui32 ServerPipesOpened;
        ui32 ServerPipesClosed;
    };

    class TConsumerTabletWithoutAcceptor : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TConsumerTabletWithoutAcceptor>>, public NTabletFlatExecutor::TTabletExecutedFlat {
    public:
        TConsumerTabletWithoutAcceptor(const TActorId &tablet, TTabletStorageInfo *info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        {
        }

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
            Cout << "Consumer loaded\n";
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
                HFunc(TEvTabletPipe::TEvServerConnected, Handle);
                HFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
                HFunc(TEvents::TEvPing, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

        void Handle(TEvents::TEvPing::TPtr &ev, const TActorContext &ctx) {
            Cout << "Got ping\n";
            UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), ctx.SelfID);
            ctx.Send(ev->Sender, new TEvents::TEvPong());
        }

        void Handle(TEvTabletPipe::TEvServerConnected::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);
            Cout << "Server pipe is opened\n";
        }

        void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Y_UNUSED(ctx);
            Cout << "Pipe reset on server\n";
        }

        void OnDetach(const TActorContext &ctx) override {
            Cout << "Consumer dead\n";
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) override {
            Cout << "Consumer dead\n";
            Y_UNUSED(ev);
            return Die(ctx);
        }
    };

Y_UNIT_TEST_SUITE(TTabletPipeTest) {
    Y_UNIT_TEST(TestOpen) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(true));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestSendWithoutWaitOpen) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestKillClientBeforServerIdKnown) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::PIPE_SERVER, NActors::NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::PIPE_CLIENT, NActors::NLog::PRI_DEBUG);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        NTabletPipe::TClientConfig config;
        config.ConnectToUserTablet = false;

        i32 i = 3;
        while (i --> 0) {
            auto client = NTabletPipe::CreateClient(sender, TTestTxConfig::TxTablet1, config);
            TActorId clientId = runtime.Register(client);

            // We want to close the client right after it has sent EvConnect to the target tablet but before
            // the client received the EvConnectResult
            runtime.SetObserverFunc([clientId, sender, &runtime](TAutoPtr<IEventHandle>& event) {
                if (event->Type == TEvTabletPipe::EvConnect) {
                    runtime.Send(new IEventHandle(clientId, sender, new TEvents::TEvPoisonPill()), 0);
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
            runtime.DispatchEvents();
        }

        {
            ForwardToTablet(runtime, TTestTxConfig::TxTablet1, sender, NActors::NewEvent<TEvPrivate::TEvGetServerPipeInfo>());
            TAutoPtr<IEventHandle> handle;
            const TEvPrivate::TEvServerPipeInfo* ev = runtime.GrabEdgeEvent<TEvPrivate::TEvServerPipeInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(ev->ServerPipesOpened, ev->ServerPipesClosed);
        }
    }

    Y_UNIT_TEST(TestSendWithoutWaitOpenToWrongTablet) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(true));
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestSendAfterOpen) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestSendAfterReboot) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        TVector<ui64> tabletIds;
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet0);
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet1);
        auto guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, true, true));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        Cout << "Reboot consumer\n";
        RebootTablet(runtime, TTestTxConfig::TxTablet1, sender);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }

        Cout << "Reboot producer\n";
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, true, true));
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestConsumerSidePipeReset) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }


        ForwardToTablet(runtime, TTestTxConfig::TxTablet1, sender, NActors::NewEvent<TEvConsumerTablet::TEvReject>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientDestroyed, 1));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestConnectReject) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet1, sender, NActors::NewEvent<TEvConsumerTablet::TEvReject>());
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestSendAfterOpenUsingTabletWithoutAcceptor) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTabletWithoutAcceptor(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, false));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestRebootUsingTabletWithoutAcceptor) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();

        TVector<ui64> tabletIds;
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet0);
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet1);
        auto guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTabletWithoutAcceptor(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, false, true));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        Cout << "Reboot consumer\n";
        RebootTablet(runtime, TTestTxConfig::TxTablet1, sender);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }

        Cout << "Reboot producer\n";
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, false, true));
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestShutdown) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false));
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>(true));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestTwoNodes) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        TActorId sender1 = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        }, 0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        }, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestLocalEventToRemotePipe) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        }, 0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        }, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        // Connect the pipe to a remote consumer and immediately push a local event while the pipe
        // is still connecting, so the event is queued and then flushed through the remote push path.
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, new TEvProducerTablet::TEvConnect(), 0);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, new TEvProducerTablet::TEvSendLocalEvent(), 0);
        // Queue a serializable ping right behind the local event, before the connect result is
        // released. If dropping the local event truncated the payload queue, this ping would be
        // lost while the pipe still answered later requests.
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, new TEvProducerTablet::TEvSend(), 0);
        // All queued events are flushed while the connect notification is being dispatched, so a
        // single wait covers both pongs: the first one proves the ping queued behind the dropped
        // local event was delivered through the survived pipe, the second one belongs to the ping
        // the producer sends when the pipe opens.
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong, 2));
            runtime.DispatchEvents(options);
        }

        // Pongs alone do not prove the original pipe survived: if it was destroyed and recreated
        // after the drop, a fresh client would deliver them as well. Check the consumer-side pipe
        // counters: exactly one pipe was opened and none was closed.
        // TEvGetServerPipeInfo is a local test event and cannot cross node boundaries, so it is
        // sent directly to the consumer tablet actor on the consumer node rather than wrapped
        // into TEvTabletResolver::TEvForward, which would need a cross-node resend.
        TActorId consumerSideSender = runtime.AllocateEdgeActor(1);
        TActorId consumerTablet = ResolveTablet(runtime, TTestTxConfig::TxTablet1, 0);
        runtime.Send(new IEventHandle(consumerTablet, consumerSideSender, new TEvPrivate::TEvGetServerPipeInfo()), 1);
        TAutoPtr<IEventHandle> handle;
        const TEvPrivate::TEvServerPipeInfo* info = runtime.GrabEdgeEvent<TEvPrivate::TEvServerPipeInfo>(handle);
        UNIT_ASSERT_VALUES_EQUAL(info->ServerPipesOpened, 1);
        UNIT_ASSERT_VALUES_EQUAL(info->ServerPipesClosed, 0);
    }

    Y_UNIT_TEST(TestClientDisconnectAfterPipeOpen) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        TActorId sender1 = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        }, 0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        }, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        TActorId proxy = runtime.GetInterconnectProxy(0, 1);
        Y_ABORT_UNLESS(proxy);
        runtime.Send(IEventHandle::Create(proxy, sender1, NActors::NewEvent<TEvInterconnect::TEvConnectNode>()), 0);
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEvent<TEvInterconnect::TEvNodeConnected>(handle);
        auto sessionId = handle->Sender;
        Cout << "SessionId: " << sessionId << "\n";

        runtime.Send(new IEventHandle(sessionId, sender1, new TEvents::TEvPoisonPill), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestSendBeforeBootTarget) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        TActorId sender = runtime.AllocateEdgeActor();
        TVector<ui64> tabletIds;
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet0);
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet1);
        auto scheduledEventsGuard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, true, true));

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            options.NonEmptyMailboxes.push_back(TEventMailboxId(sender.NodeId(), sender.Hint()));
            runtime.DispatchEvents(options);
            auto events = runtime.CaptureEvents();
            TAutoPtr<IEventHandle> handle;
            UNIT_ASSERT(GrabEvent<TEvTabletResolver::TEvForwardResult>(events, handle));
            runtime.PushEventsFront(events);
        }

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletResolver::EvForward, 15));
            runtime.DispatchEvents(options);
        }

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            options.NonEmptyMailboxes.push_back(TEventMailboxId(sender.NodeId(), sender.Hint()));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, NActors::NewEvent<TEvProducerTablet::TEvSend>());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestTwoNodesAndRebootOfProducer) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        TActorId sender1 = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        }, 0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        }, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }

        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender1);

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestTwoNodesAndRebootOfConsumer) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NActorsServices::INTERCONNECT, NActors::NLog::PRI_DEBUG);

        TActorId sender1 = runtime.AllocateEdgeActor(0);
        TActorId sender2 = runtime.AllocateEdgeActor(1);

        TVector<ui64> tabletIds;
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet0);
        tabletIds.push_back((ui64)TTestTxConfig::TxTablet1);
        auto guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender1);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TProducerTablet(tablet, info);
        }, 0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet1, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TConsumerTablet(tablet, info);
        }, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 2));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, true, true), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }

        RebootTablet(runtime, TTestTxConfig::TxTablet1, sender2, 1);

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvConnect>(false, true, true), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvClientConnected, 1));
            runtime.DispatchEvents(options);
        }

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, NActors::NewEvent<TEvProducerTablet::TEvSend>(), 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::THelloWorld::Pong));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestRewriteSameNode) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        TActorId edge1 = runtime.AllocateEdgeActor(0);
        TActorId edge2 = runtime.AllocateEdgeActor(1);

        // Make an event that is from edge1 to edge2, but rewritten for edge1
        auto event = IEventHandle::Create(edge2, edge1, NActors::NewEvent<TEvents::TEvWakeup>());
        event->Rewrite(TEvents::TSystem::Wakeup, edge1);

        // We send this event from node 1, which should be delivered to edge1
        runtime.Send(event, 0, /* viaActorSystem */ true);

        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEvent<TEvents::TEvWakeup>(handle);
        UNIT_ASSERT(handle);
        UNIT_ASSERT_C(handle->Recipient == edge2, "Event recipient " << handle->Recipient << " != " << edge2);
        UNIT_ASSERT_C(handle->GetRecipientRewrite() == edge1, "Event rewrite recipient " << handle->GetRecipientRewrite() << " != " << edge1);
    }

    class TEchoTablet : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TEchoTablet>>, public NTabletFlatExecutor::TTabletExecutedFlat {
    public:
        TEchoTablet(const TActorId &tablet, TTabletStorageInfo *info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        {
        }

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
                IgnoreFunc(TEvTabletPipe::TEvServerConnected);
                IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);
                HFunc(TEvents::TEvPing, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

        void SendViaSession(const TActorId &sessionId, const TActorContext &ctx, const TActorId &recipient, TAutoPtr<IEventBase> msg, ui32 flags = 0, ui64 cookie = 0) {
            TAutoPtr<IEventHandle> ev = new IEventHandle(recipient, ctx.SelfID, msg.Release(), flags, cookie);

            if (sessionId) {
                ev->Rewrite(TEvInterconnect::EvForward, sessionId);
            }

            ctx.Send(ev);
        }

        void Handle(TEvents::TEvPing::TPtr &ev, const TActorContext &ctx) {
            UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), ctx.SelfID);

            if (ev->Sender.NodeId() != ctx.SelfID.NodeId()) {
                UNIT_ASSERT(ev->InterconnectSession);
            } else {
                UNIT_ASSERT(!ev->InterconnectSession);
            }

            SendViaSession(ev->InterconnectSession, ctx, ev->Sender, new TEvents::TEvPong());
        }

        void OnDetach(const TActorContext &ctx) override {
            Cout << "Tablet dead\n";
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) override {
            Cout << "Tablet dead\n";
            Y_UNUSED(ev);
            return Die(ctx);
        }
    };

    Y_UNIT_TEST(TestInterconnectSession) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NActorsServices::INTERCONNECT, NActors::NLog::PRI_DEBUG);

        TActorId sender1 = runtime.AllocateEdgeActor(0);
        TActorId sender2 = runtime.AllocateEdgeActor(1);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy), [](const TActorId & tablet, TTabletStorageInfo* info) {
            return new TEchoTablet(tablet, info);
        });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        TAutoPtr<IEventHandle> handle;

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender1, new TEvents::TEvPing(), /* node index */ 0);
        runtime.GrabEdgeEvent<TEvents::TEvPong>(handle);
        UNIT_ASSERT(handle);
        UNIT_ASSERT_C(handle->Recipient == sender1, "Event recipient " << handle->Recipient << " != " << sender1);

        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender2, new TEvents::TEvPing(), /* node index */ 1);
        runtime.GrabEdgeEvent<TEvents::TEvPong>(handle);
        UNIT_ASSERT(handle);
        UNIT_ASSERT_C(handle->Recipient == sender2, "Event recipient " << handle->Recipient << " != " << sender2);
    }

    class TTabletWithVersionInfo
        : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TTabletWithVersionInfo>>
        , public NTabletFlatExecutor::TTabletExecutedFlat
    {
    public:
        TTabletWithVersionInfo(const TActorId &tablet, TTabletStorageInfo *info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        {}

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx, "my version info");
        }

        void OnDetach(const TActorContext &ctx) override {
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &, const TActorContext &ctx) override {
            return Die(ctx);
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }
    };

    Y_UNIT_TEST(TestPipeWithVersionInfo) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        CreateTestBootstrapper(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletWithVersionInfo(tablet, info);
            });

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender = runtime.AllocateEdgeActor();
        auto client = runtime.Register(NTabletPipe::CreateClient(sender, TTestTxConfig::TxTablet0));
        {
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->VersionInfo, "my version info");
        }
        Y_UNUSED(client);
    }

    class THintedTabletActor : public TActor<THintedTabletActor> {
    public:
        THintedTabletActor()
            : TActor(&TThis::StateWork)
        {}

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTabletPipe::TEvConnect, Handle);
            }
        }

        void Handle(TEvTabletPipe::TEvConnect::TPtr& ev) {
            auto* msg = ev->Get();
            auto tabletId = msg->Record.GetTabletId();
            auto clientId = ActorIdFromProto(msg->Record.GetClientId());
            Send(ev->Sender,
                new TEvTabletPipe::TEvConnectResult(NKikimrProto::OK,
                    tabletId, clientId, /* serverId */ SelfId(),
                    /* leader */ true,
                    /* generation */ 1,
                    /* versionInfo */ "hint actor"));
        }
    };

    Y_UNIT_TEST(TestPipeConnectToHint) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);

        auto hint = runtime.Register(new THintedTabletActor());
        auto sender = runtime.AllocateEdgeActor();
        auto client = runtime.Register(NTabletPipe::CreateClient(sender, 12345, NTabletPipe::TClientConfig{
            .HintTablet = hint,
        }));
        {
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->ServerId, hint);
            UNIT_ASSERT_VALUES_EQUAL(msg->VersionInfo, "hint actor");
        }
        Y_UNUSED(client);
    }

    struct TGenerationHintPipe {
        static constexpr ui64 TabletId = 12345;
        TTestBasicRuntime Runtime;
        TActorId Owner;
        TActorId Stranger;
        TActorId Server;
        TActorId ResolvedTabletActor;
        TActorId Client;
        TTestActorRuntimeBase::TEventObserverHolder ResolverObserver;
        TTestActorRuntimeBase::TEventObserverHolder EventObserver;
        TTestActorRuntimeBase::TEventObserverHolder RetryObserver;
        TTestActorRuntimeBase::TEventObserverHolder NodeObserver;
        std::deque<TEvTabletPipe::TEvClientRetry::TPtr> Retries;
        std::deque<TEvTabletResolver::TEvForward::TPtr> HeldLookups;
        std::deque<TEvInterconnect::TEvNodeConnected::TPtr> HeldConnections;
        std::vector<std::pair<NKikimrProto::EReplyStatus, ui64>> Connections;
        std::set<ui64> ConnectCookies;
        size_t Lookups = 0;
        size_t Connects = 0;
        size_t Payloads = 0;
        size_t PeerCloses = 0;
        size_t Destroyed = 0;
        bool HoldLookups = false;
        bool HoldNodeConnections = false;
        const ui32 ServerNode;

        explicit TGenerationHintPipe(bool instantRetry = false, bool remote = false, bool knownActor = true)
            : Runtime(remote ? 2 : 1)
            , HoldNodeConnections(remote)
            , ServerNode(remote ? 1 : 0)
        {
            SetupTabletServices(Runtime);
            Owner = Runtime.AllocateEdgeActor();
            Stranger = Runtime.AllocateEdgeActor();
            Server = Runtime.AllocateEdgeActor(ServerNode);
            ResolvedTabletActor = Server;
            ResolverObserver = Runtime.AddObserver<TEvTabletResolver::TEvForward>([&](auto& ev) {
                if (ev->Sender == Client) {
                    ++Lookups;
                    if (HoldLookups) {
                        HeldLookups.emplace_back(ev.Release());
                    } else {
                        ReplyLookup(ev->GetRecipientRewrite(), ResolvedTabletActor);
                        ev.Reset();
                    }
                }
            });
            EventObserver = Runtime.AddObserver<IEventHandle>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == Server) {
                    if (ev->GetTypeRewrite() == TEvTabletPipe::EvConnect) {
                        ConnectCookies.insert(ev->Cookie);
                        Connects = ConnectCookies.size();
                    } else if (ev->GetTypeRewrite() == TEvTabletPipe::EvPeerClosed) {
                        ++PeerCloses;
                        ev.Reset();
                    } else if (ev->GetTypeRewrite() == TEvTabletPipe::EvSend
                            && ev->Type == TEvents::TEvPing::EventType) {
                        ++Payloads;
                        ev.Reset();
                    } else if (ev->GetTypeRewrite() == TEvTabletPipe::EvPush
                            && ev->template Get<TEvTabletPipe::TEvPush>()->Record.GetType() == TEvents::TEvPing::EventType) {
                        ++Payloads;
                        ev.Reset();
                    }
                } else if (ev->GetRecipientRewrite() == Owner) {
                    if (ev->GetTypeRewrite() == TEvTabletPipe::EvClientConnected) {
                        const auto* msg = ev->template Get<TEvTabletPipe::TEvClientConnected>();
                        UNIT_ASSERT_VALUES_EQUAL(msg->ClientId, Client);
                        Connections.emplace_back(msg->Status, msg->Generation);
                        ev.Reset();
                    } else if (ev->GetTypeRewrite() == TEvTabletPipe::EvClientDestroyed) {
                        ++Destroyed;
                        ev.Reset();
                    }
                }
            });
            // Withhold real retry timers until a test explicitly releases them.
            // A held timer must not be mistaken for an immediate retry.
            RetryObserver = Runtime.AddObserver<TEvTabletPipe::TEvClientRetry>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == Client) {
                    Retries.emplace_back(ev.Release());
                }
            });
            NodeObserver = Runtime.AddObserver<TEvInterconnect::TEvNodeConnected>([&](auto& ev) {
                if (HoldNodeConnections && ev->GetRecipientRewrite() == Client) {
                    HeldConnections.emplace_back(ev.Release());
                }
            });
            NTabletPipe::TClientConfig config;
            config.HintTablet = Server;
            config.HintTabletActor = knownActor ? ResolvedTabletActor : TActorId{};
            config.RetryPolicy = {
                .MinRetryTime = TDuration::MilliSeconds(100),
                .MaxRetryTime = TDuration::MilliSeconds(100),
                .BackoffMultiplier = 1,
                .DoFirstRetryInstantly = instantRetry,
            };
            Client = Runtime.Register(NTabletPipe::CreateClient(Owner, TabletId, config));
            Runtime.EnableScheduleForActor(Client);
        }

        template <typename TCondition>
        void Wait(const char* description, TCondition condition) {
            const auto deadline = Runtime.GetCurrentTime() + TDuration::Seconds(10);
            while (!condition() && Runtime.GetCurrentTime() < deadline) {
                Runtime.SimulateSleep(TDuration::MilliSeconds(10));
            }
            UNIT_ASSERT_C(condition(), description);
        }

        ui64 NextConnect() {
            auto request = Runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvConnect>(Server, TDuration::Seconds(10));
            UNIT_ASSERT_C(request, "pipe did not send a connection request");
            UNIT_ASSERT_VALUES_EQUAL(request->Sender, Client);
            return request->Cookie;
        }

        void Reply(ui64 cookie, ui64 generation, NKikimrProto::EReplyStatus status = NKikimrProto::OK) {
            Runtime.Send(new IEventHandle(Client, Server,
                new TEvTabletPipe::TEvConnectResult(status, TabletId, Client,
                    status == NKikimrProto::OK ? Server : TActorId{}, true, generation, {}), 0, cookie),
                ServerNode, true);
        }

        void Accept(ui64 cookie, ui64 generation) {
            const auto count = Connections.size();
            Reply(cookie, generation);
            Wait("successful pipe connection", [&] { return Connections.size() > count; });
            UNIT_ASSERT_VALUES_EQUAL(Connections.back().first, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(Connections.back().second, generation);
        }

        void Hint(ui64 generation, bool fromOwner = true, TActorId tabletActor = {}) {
            Runtime.Send(IEventHandle::Create(Client, fromOwner ? Owner : Stranger,
                NActors::NewEvent<TEvTabletPipe::TEvClientUpdateGeneration>(generation,
                    tabletActor ? tabletActor : ResolvedTabletActor)), 0, true);
        }

        void ReplyLookup(TActorId resolver, TActorId tabletActor) {
            Runtime.Send(IEventHandle::Create(Client, resolver,
                NActors::NewEvent<TEvTabletResolver::TEvForwardResult>(TabletId, tabletActor, Server, Lookups)));
        }

        void ReleaseLookup(size_t index, TActorId tabletActor) {
            auto request = std::move(HeldLookups.at(index));
            ReplyLookup(request->GetRecipientRewrite(), tabletActor);
        }

        void QueuePayload() {
            auto event = MakeHolder<IEventHandle>(Client, Owner, new TEvents::TEvPing());
            event->Rewrite(TEvTabletPipe::EvSend, Client);
            Runtime.Send(event.Release(), 0, true);
        }

        void Tick() {
            Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        void WaitForRetries(size_t count) {
            Wait("scheduled retry timer", [&] { return Retries.size() >= count; });
        }

        void ReleaseRetry(size_t index) {
            RetryObserver.Remove();
            Runtime.Send(Retries.at(index).Release(), 0, true);
        }
    };

    Y_UNIT_TEST(TestGenerationHintPreservesInFlightConnection) {
        TGenerationHintPipe f;
        const ui64 request = f.NextConnect();
        f.QueuePayload();
        f.Hint(2);
        f.Tick();
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 1);
        UNIT_ASSERT(f.Connections.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.PeerCloses, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Payloads, 0);
        f.Accept(request, 2);
        f.Wait("payload after preserved handshake", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
    }

    Y_UNIT_TEST(TestGenerationHintPreservesUnknownActorInFlight) {
        TGenerationHintPipe f(false, false, false);
        const ui64 request = f.NextConnect();
        f.QueuePayload();
        f.Hint(2);
        f.Tick();
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 1);
        UNIT_ASSERT(f.Connections.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.PeerCloses, 0);
        f.Accept(request, 2);
        f.Wait("payload after unknown-identity handshake", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
    }

    Y_UNIT_TEST(TestGenerationHintRejectsOldHandshakeBeforePayload) {
        TGenerationHintPipe f;
        const ui64 request = f.NextConnect();
        f.QueuePayload();
        f.Hint(2);
        f.Tick();
        f.Reply(request, 1);
        f.WaitForRetries(1);
        UNIT_ASSERT(f.Connections.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Payloads, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.PeerCloses, 1);
        // A new hint wakes the retry while the genuine scheduled timer remains held.
        f.Hint(3);
        f.Accept(f.NextConnect(), 3);
        f.Wait("queued payload after rejecting the old generation", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
    }

    Y_UNIT_TEST(TestGenerationHintWakesRetryAndIgnoresOldTimer) {
        TGenerationHintPipe f;
        const ui64 first = f.NextConnect();
        f.QueuePayload();
        f.Reply(first, 1, NKikimrProto::TRYLATER);
        f.WaitForRetries(1);
        f.Hint(2);
        const ui64 second = f.NextConnect();
        f.Reply(second, 1, NKikimrProto::TRYLATER);
        f.WaitForRetries(2);
        const auto lookups = f.Lookups;
        f.Hint(2);
        f.Hint(1);
        f.Hint(0);
        f.Hint(9, false);
        f.Tick();
        UNIT_ASSERT_VALUES_EQUAL(f.Lookups, lookups);
        f.ReleaseRetry(0);
        f.Tick();
        UNIT_ASSERT_VALUES_EQUAL(f.Lookups, lookups);
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 2);
        UNIT_ASSERT(f.Connections.empty());
        f.ReleaseRetry(1);
        f.Accept(f.NextConnect(), 2);
        f.Wait("payload after the current retry timer", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 3);
    }

    Y_UNIT_TEST(TestGenerationHintKeepsCurrentWorkingPipe) {
        TGenerationHintPipe f;
        f.Accept(f.NextConnect(), 5);
        f.Hint(3, true, f.Runtime.AllocateEdgeActor());
        f.Hint(3);
        f.Hint(2);
        f.Hint(0);
        f.Hint(9, false);
        f.Hint(5);
        f.QueuePayload();
        f.Wait("payload through the current working pipe", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Connections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.PeerCloses, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
    }

    Y_UNIT_TEST(TestGenerationHintClosesObsoleteWorkingPipe) {
        TGenerationHintPipe f;
        f.Accept(f.NextConnect(), 1);
        f.Hint(2);
        f.QueuePayload();
        f.Wait("ordinary owner disconnect notifications", [&] { return f.Destroyed == 1 && f.PeerCloses == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.PeerCloses, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Payloads, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Connections.size(), 1);
    }

    void CheckGenerationHintReplacesOldAttempt(bool remote) {
        TGenerationHintPipe f(true, remote);
        if (remote) {
            f.Wait("old interconnect notification", [&] { return !f.HeldConnections.empty(); });
        } else {
            f.NextConnect(); // The old target never answers this request.
        }
        const auto newActor = f.Runtime.AllocateEdgeActor(f.ServerNode);
        f.ResolvedTabletActor = newActor;
        f.HoldNodeConnections = false;
        f.QueuePayload();
        f.Hint(2);
        f.Accept(f.NextConnect(), 2);
        f.Wait("payload after abandoning the old attempt", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, remote ? 1 : 2);
        UNIT_ASSERT(f.Retries.empty());
    }

    Y_UNIT_TEST(TestGenerationHintReplacesOldInFlightAttempt) {
        CheckGenerationHintReplacesOldAttempt(false);
    }

    Y_UNIT_TEST(TestGenerationHintReplacesPendingInterconnectOnSameNode) {
        CheckGenerationHintReplacesOldAttempt(true);
    }

    Y_UNIT_TEST(TestGenerationHintDoesNotPinResolvedIncarnation) {
        TGenerationHintPipe f(true);
        const auto first = f.NextConnect();
        // Leave the next lookup in flight before learning about generation 3.
        f.HoldLookups = true;
        f.Reply(first, 1, NKikimrProto::TRYLATER);
        f.Wait("lookup before the generation hint", [&] { return !f.HeldLookups.empty(); });
        const auto actor3 = f.Runtime.AllocateEdgeActor();
        f.Hint(3, true, actor3);
        f.Tick();
        // Generation 4 may have replaced the hinted actor before that lookup
        // completes. Refresh once, then accept the newer incarnation.
        const auto actor4 = f.Runtime.AllocateEdgeActor();
        f.ResolvedTabletActor = actor4;
        f.HoldLookups = false;
        f.ReleaseLookup(0, actor4);
        f.Accept(f.NextConnect(), 4);
        f.QueuePayload();
        f.Wait("payload through the newer resolved incarnation", [&] { return f.Payloads == 1; });
        UNIT_ASSERT_VALUES_EQUAL(f.Connections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Destroyed, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Connects, 2);
    }


    class TTabletStuckOnStop
        : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TTabletStuckOnStop>>
        , public NTabletFlatExecutor::TTabletExecutedFlat
    {
    public:
        TTabletStuckOnStop(const TActorId& tablet, TTabletStorageInfo* info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        {}

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
        }

        void OnDetach(const TActorContext& ctx) override {
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) override {
            return Die(ctx);
        }

        void OnTabletStop(TEvTablet::TEvTabletStop::TPtr&, const TActorContext&) override {
            Cerr << "... received OnTabletStop" << Endl;
            // refuse to stop
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }
    };

    Y_UNIT_TEST(TestPipeReconnectAfterRestartWithoutRetries) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);

        StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            1);

        {
            Cerr << "... waiting for boot1" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender1 = runtime.AllocateEdgeActor();
        auto client1 = runtime.Register(NTabletPipe::CreateClient(sender1, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .ExpectShutdown = true,
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client1);

        ui32 gen1;
        {
            Cerr << "... waiting for connect1" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender1);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen1 = msg->Generation;
        }

        StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            2);

        {
            Cerr << "... waiting for boot2" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        {
            Cerr << "... waiting for client shutting down notification" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientShuttingDown>(sender1);
            UNIT_ASSERT(ev);
        }

        auto sender2 = runtime.AllocateEdgeActor();
        for (int i = 0; i < 30; ++i) {
            // overload tablet resolver with unrelated queries
            runtime.Send(IEventHandle::Create(MakeTabletResolverID(), TActorId(),
                NActors::NewEvent<TEvTabletResolver::TEvForward>(TTestTxConfig::TxTablet0 + 1 + i, nullptr)));
        }
        auto client2 = runtime.Register(NTabletPipe::CreateClient(sender2, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .ExpectShutdown = true,
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client2);

        ui32 gen2;
        {
            Cerr << "... waiting for connect2" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen2 = msg->Generation;
        }

        UNIT_ASSERT_C(gen2 > gen1, "gen1: " << gen1 << ", gen2: " << gen2);
    }

    Y_UNIT_TEST(TestPipeReconnectAfterKillWithoutRetries) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            1);

        {
            Cerr << "... waiting for boot1" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender1 = runtime.AllocateEdgeActor();
        auto client1 = runtime.Register(NTabletPipe::CreateClient(sender1, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client1);

        ui32 gen1;
        {
            Cerr << "... waiting for connect1" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender1);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen1 = msg->Generation;
        }

        runtime.Send(tablet1, TActorId(), new TEvents::TEvPoison);

        StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            2);

        {
            Cerr << "... waiting for boot2" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        {
            Cerr << "... waiting for client destroyed notification" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(sender1);
            UNIT_ASSERT(ev);
        }

        auto sender2 = runtime.AllocateEdgeActor();
        for (int i = 0; i < 30; ++i) {
            // overload tablet resolver with unrelated queries
            runtime.Send(IEventHandle::Create(MakeTabletResolverID(), TActorId(),
                NActors::NewEvent<TEvTabletResolver::TEvForward>(TTestTxConfig::TxTablet0 + 1 + i, nullptr)));
        }
        auto client2 = runtime.Register(NTabletPipe::CreateClient(sender2, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client2);

        ui32 gen2;
        {
            Cerr << "... waiting for connect2" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen2 = msg->Generation;
        }

        UNIT_ASSERT_C(gen2 > gen1, "gen1: " << gen1 << ", gen2: " << gen2);
    }

    Y_UNIT_TEST(TestPipeConnectAfterKillWithoutRetries) {
        TTestBasicRuntime runtime(3);
        // runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, NActors::NLog::PRI_TRACE);
        SetupTabletServices(runtime);

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            1);

        {
            Cerr << "... waiting for boot1" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender1 = runtime.AllocateEdgeActor();
        auto client1 = runtime.Register(NTabletPipe::CreateClient(sender1, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client1);

        ui32 gen1;
        {
            Cerr << "... waiting for connect1" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender1);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen1 = msg->Generation;
        }

        runtime.Send(client1, sender1, new TEvents::TEvPoison);
        {
            Cerr << "... waiting for client destroyed notification" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(sender1);
            UNIT_ASSERT(ev);
        }

        runtime.Send(tablet1, TActorId(), new TEvents::TEvPoison);
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            2);

        {
            Cerr << "... waiting for boot2" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender2 = runtime.AllocateEdgeActor();
        for (int i = 0; i < 30; ++i) {
            // overload tablet resolver with unrelated queries
            runtime.Send(IEventHandle::Create(MakeTabletResolverID(), TActorId(),
                NActors::NewEvent<TEvTabletResolver::TEvForward>(TTestTxConfig::TxTablet0 + 1 + i, nullptr)));
        }
        auto client2 = runtime.Register(NTabletPipe::CreateClient(sender2, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client2);

        ui32 gen2;
        {
            Cerr << "... waiting for connect2" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            gen2 = msg->Generation;
        }

        UNIT_ASSERT_C(gen2 > gen1, "gen1: " << gen1 << ", gen2: " << gen2);
    }

    Y_UNIT_TEST(TestPipeConnectLoopUnknownTabletWithoutRetries) {
        TTestBasicRuntime runtime(3);
        // runtime.SetLogPriority(NKikimrServices::STATESTORAGE, NActors::NLog::PRI_TRACE);
        // runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, NActors::NLog::PRI_TRACE);
        SetupTabletServices(runtime);

        auto ts1 = runtime.GetCurrentTime();
        for (int i = 1; i <= 10; ++i) {
            auto sender2 = runtime.AllocateEdgeActor();
            auto client2 = runtime.Register(NTabletPipe::CreateClient(sender2, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
                .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
            }));
            Y_UNUSED(client2);
            Cerr << "... waiting for connect" << i << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::ERROR);
        }
        auto ts2 = runtime.GetCurrentTime();
        auto d = ts2 - ts1;

        UNIT_ASSERT_C(d > TDuration::MilliSeconds(10), "10 connect attempts required " << d);
    }

    Y_UNIT_TEST(TestPipeConnectLoopLeaderDownWithoutRetries) {
        TTestBasicRuntime runtime(3);
        // runtime.SetLogPriority(NKikimrServices::STATESTORAGE, NActors::NLog::PRI_TRACE);
        // runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, NActors::NLog::PRI_TRACE);
        SetupTabletServices(runtime);

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::Dummy),
            [](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TTabletStuckOnStop(tablet, info);
            },
            1);

        {
            Cerr << "... waiting for boot1" << Endl;
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot, 1));
            runtime.DispatchEvents(options);
        }

        auto sender1 = runtime.AllocateEdgeActor();
        auto client1 = runtime.Register(NTabletPipe::CreateClient(sender1, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
        }));
        Y_UNUSED(client1);

        {
            Cerr << "... waiting for connect1" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender1);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
        }

        runtime.Send(client1, sender1, new TEvents::TEvPoison);
        {
            Cerr << "... waiting for client destroyed notification" << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(sender1);
            UNIT_ASSERT(ev);
        }

        runtime.Send(tablet1, TActorId(), new TEvents::TEvPoison);
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        auto ts1 = runtime.GetCurrentTime();
        for (int i = 2; i <= 11; ++i) {
            auto sender2 = runtime.AllocateEdgeActor();
            auto client2 = runtime.Register(NTabletPipe::CreateClient(sender2, TTestTxConfig::TxTablet0, NTabletPipe::TClientConfig{
                .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries(),
            }));
            Y_UNUSED(client2);
            Cerr << "... waiting for connect" << i << Endl;
            auto ev = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT(ev);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::ERROR);
        }
        auto ts2 = runtime.GetCurrentTime();
        auto d = ts2 - ts1;

        UNIT_ASSERT_C(d > TDuration::MilliSeconds(10), "10 reconnect attempts required " << d);
    }

}

}
