#include "actorsystem.h"

#include "actor_bootstrapped.h"
#include "events.h"
#include "executor_pool_basic.h"
#include "hfunc.h"
#include "interconnect.h"
#include "scheduler_basic.h"

#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/scope.h>
#include <util/system/event.h>

#include <thread>

using namespace NActors;

Y_UNIT_TEST_SUITE(TActorSystemTest) {

    class TTestActor: public TActor<TTestActor> {
    public:
        TTestActor()
            : TActor{&TThis::Main}
        {
        }

        STATEFN(Main) {
            Y_UNUSED(ev);
        }
    };

    THolder<TTestActorRuntimeBase> CreateRuntime() {
        auto runtime = MakeHolder<TTestActorRuntimeBase>();
        runtime->SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) { return false; });
        runtime->Initialize();
        return runtime;
    }

    Y_UNIT_TEST(LocalService) {
        THolder<TTestActorRuntimeBase> runtime = CreateRuntime();
        auto actorA = runtime->Register(new TTestActor);
        auto actorB = runtime->Register(new TTestActor);

        TActorId myServiceId{0, TStringBuf{"my-service"}};

        auto prevActorId = runtime->RegisterService(myServiceId, actorA);
        UNIT_ASSERT(!prevActorId);
        UNIT_ASSERT_EQUAL(runtime->GetLocalServiceId(myServiceId), actorA);

        prevActorId = runtime->RegisterService(myServiceId, actorB);
        UNIT_ASSERT(prevActorId);
        UNIT_ASSERT_EQUAL(prevActorId, actorA);
        UNIT_ASSERT_EQUAL(runtime->GetLocalServiceId(myServiceId), actorB);
    }

    constexpr ui32 SelfNodeId = 1;
    constexpr ui32 NodeWithoutProxy = 2;

    struct TSafeSenderProbe {
        std::shared_ptr<const TActorSystem::TSafeSender> Sender;
        TActorId Recipient;
        bool SentDuringPrepare = false;
        bool SentBeforeExecutorStart = false;
        bool SentDuringStop = false;

        bool Send(ui64 cookie = 0) const {
            return Sender->Send(std::make_unique<IEventHandle>(Recipient, TActorId(), new TEvents::TEvPing, 0, cookie));
        }
    };

    class TSafeSenderProbeScheduler final : public TMockSchedulerThread {
    public:
        explicit TSafeSenderProbeScheduler(TSafeSenderProbe& probe)
            : Probe(probe)
        {}

        void Prepare(TActorSystem* system, volatile ui64* timestamp, volatile ui64* monotonic) override {
            TMockSchedulerThread::Prepare(system, timestamp, monotonic);
            Probe.Recipient = system->Register(new TTestActor);
            Probe.SentDuringPrepare = Probe.Send();
        }

    private:
        TSafeSenderProbe& Probe;
    };

    class TSafeSenderProbePool final : public TBasicExecutorPool {
    public:
        explicit TSafeSenderProbePool(TSafeSenderProbe& probe)
            : TBasicExecutorPool(0, 1, 10, "basic")
            , Probe(probe)
        {}

        void Start() override {
            Probe.SentBeforeExecutorStart = Probe.Send();
            TBasicExecutorPool::Start();
        }

    private:
        TSafeSenderProbe& Probe;
    };

    class TSafeSenderProbeSubSystem final : public ISubSystem {
    public:
        explicit TSafeSenderProbeSubSystem(TSafeSenderProbe& probe)
            : Probe(probe)
        {}

        void OnBeforeStop(TActorSystem&) override {
            Probe.SentDuringStop = Probe.Send();
        }

    private:
        TSafeSenderProbe& Probe;
    };

    Y_UNIT_TEST(SafeSenderIsEnabledOnlyWhileDispatchIsReady) {
        TSafeSenderProbe probe;
        {
            auto setup = MakeHolder<TActorSystemSetup>();
            setup->NodeId = SelfNodeId;
            setup->ExecutorsCount = 1;
            setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
            setup->Executors[0] = new TSafeSenderProbePool(probe);
            setup->Scheduler = new TSafeSenderProbeScheduler(probe);
            setup->RegisterSubSystem(std::make_unique<TSafeSenderProbeSubSystem>(probe));
            TActorSystem system(setup);
            probe.Sender = system.GetSafeSender();

            UNIT_ASSERT(!probe.Send());
            system.Start();
            const bool sentWhileRunning = probe.Send();
            system.Stop();
            UNIT_ASSERT(!probe.SentDuringPrepare);
            UNIT_ASSERT(probe.SentBeforeExecutorStart);
            UNIT_ASSERT(sentWhileRunning);
            UNIT_ASSERT(!probe.SentDuringStop);
            UNIT_ASSERT(!probe.Send());
        }
        UNIT_ASSERT(!probe.Send());
    }

    struct TSafeSenderStopProbe {
        TManualEvent SendEntered;
        TManualEvent ResumeSend;
        TManualEvent SendDispatched;
        TManualEvent StopEntered;
        TManualEvent ResumeStop;
        bool SendDispatchedAtStop = false;
    };

    class TBlockingSendPool final : public TBasicExecutorPool {
    public:
        static constexpr ui64 BlockingCookie = 1;
        static constexpr ui64 GateProbeCookie = 2;

        explicit TBlockingSendPool(TSafeSenderStopProbe& probe)
            : TBasicExecutorPool(0, 1, 10, "basic")
            , Probe(probe)
        {}

        bool Send(std::unique_ptr<IEventHandle>& event) override {
            if (event->Cookie == GateProbeCookie) {
                event.reset();
                return true;
            }
            if (event->Cookie == BlockingCookie) {
                Probe.SendEntered.Signal();
                Probe.ResumeSend.WaitI();
                const bool sent = TBasicExecutorPool::Send(event);
                Probe.SendDispatched.Signal();
                return sent;
            }
            return TBasicExecutorPool::Send(event);
        }

    private:
        TSafeSenderStopProbe& Probe;
    };

    class TSafeSenderStopSubSystem final : public ISubSystem {
    public:
        explicit TSafeSenderStopSubSystem(TSafeSenderStopProbe& probe)
            : Probe(probe)
        {}

        void OnBeforeStop(TActorSystem&) override {
            Probe.SendDispatchedAtStop = Probe.SendDispatched.WaitT(TDuration::Zero());
            Probe.StopEntered.Signal();
            // Keep the pool alive for the sender even if Stop entered this hook too early.
            Probe.ResumeStop.WaitI();
        }

    private:
        TSafeSenderStopProbe& Probe;
    };

    Y_UNIT_TEST(SafeSenderDrainsAnInFlightSendBeforeStop) {
        const auto timeout = TDuration::Seconds(10);
        TSafeSenderProbe probe;
        TSafeSenderStopProbe stopProbe;
        TManualEvent gateClosed;
        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = SelfNodeId;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
        setup->Executors[0] = new TBlockingSendPool(stopProbe);
        setup->Scheduler = new TMockSchedulerThread;
        setup->RegisterSubSystem(std::make_unique<TSafeSenderStopSubSystem>(stopProbe));
        TActorSystem system(setup);
        Y_DEFER {
            stopProbe.ResumeStop.Signal();
            system.Stop();
        };
        system.Start();
        probe.Sender = system.GetSafeSender();
        probe.Recipient = system.Register(new TTestActor);

        bool firstSendAccepted = false;
        {
            std::jthread sender;
            std::jthread stopper;
            std::jthread prober;
            Y_DEFER {
                stopProbe.ResumeSend.Signal();
                if (sender.joinable()) {
                    sender.join();
                }
                prober.request_stop();
                if (prober.joinable()) {
                    prober.join();
                }
                stopProbe.ResumeStop.Signal();
            };

            sender = std::jthread([&] {
                firstSendAccepted = probe.Send(TBlockingSendPool::BlockingCookie);
            });
            UNIT_ASSERT_C(stopProbe.SendEntered.WaitT(timeout), "The first send did not reach the pool");
            stopper = std::jthread([&] { system.Stop(); });
            prober = std::jthread([&](std::stop_token stop) {
                while (!stop.stop_requested()) {
                    if (!probe.Send(TBlockingSendPool::GateProbeCookie)) {
                        gateClosed.Signal();
                        return;
                    }
                    Sleep(TDuration::MilliSeconds(1));
                }
            });

            UNIT_ASSERT_C(gateClosed.WaitT(timeout), "Safe sender did not reject a send while dispatch was blocked");
            UNIT_ASSERT_C(!stopProbe.StopEntered.WaitT(TDuration::MilliSeconds(100)),
                "Stop reached its subsystem hook while dispatch was blocked");
        }

        UNIT_ASSERT(firstSendAccepted);
        UNIT_ASSERT(stopProbe.SendDispatchedAtStop);
        UNIT_ASSERT(!probe.Send());
    }

    class TUndeliveredProbe: public TActorBootstrapped<TUndeliveredProbe> {
    public:
        TUndeliveredProbe(const TActorId& target, ui32 flags, TActorId& undeliveredSender, TManualEvent& done)
            : Target(target)
            , Flags(flags)
            , UndeliveredSender(undeliveredSender)
            , Done(done)
        {}

        void Bootstrap() {
            Become(&TThis::StateWork);
            Send(Target, new TEvents::TEvPing, Flags);
        }

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvUndelivered, Handle);
            }
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            UndeliveredSender = ev->Sender;
            Done.Signal();
        }

    private:
        const TActorId Target;
        const ui32 Flags;
        TActorId& UndeliveredSender;
        TManualEvent& Done;
    };

    TActorId GetUndeliveredSender(ui32 flags) {
        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = SelfNodeId;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);
        setup->Executors[0] = new TBasicExecutorPool(0, 1, 10, "basic");
        setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());
        setup->Interconnect.ProxyActors.resize(NodeWithoutProxy + 1);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TActorId undeliveredSender;
        TManualEvent done;
        actorSystem.Register(new TUndeliveredProbe(
            TActorId(NodeWithoutProxy, 0, 12345, 0), flags, undeliveredSender, done));
        UNIT_ASSERT_C(done.WaitT(TDuration::Seconds(30)), "TEvUndelivered was never received");

        actorSystem.Stop();
        return undeliveredSender;
    }

    Y_UNIT_TEST(UndeliveredKeepsRecipientNodeId) {
        const auto sender = GetUndeliveredSender(IEventHandle::FlagTrackDelivery);
        UNIT_ASSERT_VALUES_EQUAL_C(sender.NodeId(), NodeWithoutProxy,
            "TEvUndelivered must be attributed to the node the event was addressed to, got sender " << sender);
    }

    Y_UNIT_TEST(UndeliveredKeepsRecipientNodeIdWhenSubscribedOnSession) {
        const auto sender = GetUndeliveredSender(
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
        UNIT_ASSERT_VALUES_EQUAL_C(sender.NodeId(), NodeWithoutProxy,
            "TEvUndelivered must be attributed to the node the event was addressed to, got sender " << sender);
    }
    // The barrier shares the observer's mailbox with every synchronous routing
    // result, so duplicate notifications are checked without a timed sleep.
    class TNondeliveryObserver: public TActor<TNondeliveryObserver> {
    public:
        TNondeliveryObserver(TVector<std::unique_ptr<IEventHandle>>& events, TManualEvent& done)
            : TActor(&TThis::StateWork)
            , Events(events)
            , Done(done)
        {}

        STATEFN(StateWork) {
            if (ev->GetTypeRewrite() == TEvents::TEvPing::EventType) {
                Done.Signal();
            } else {
                Events.emplace_back(ev.Release());
            }
        }

    private:
        TVector<std::unique_ptr<IEventHandle>>& Events;
        TManualEvent& Done;
    };

    void CheckInterconnectProxyRouting(ui32 destinationNode) {
        constexpr ui32 staticNodeId = 10001;
        TVector<std::unique_ptr<IEventHandle>> events;
        TVector<ui32> createdProxies;
        TManualEvent done;

        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = SelfNodeId;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
        setup->Executors[0] = new TBasicExecutorPool(0, 1, 10, "basic");
        setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());
        // Model a sparse startup nameservice table with a high maximum node ID.
        setup->Interconnect.ProxyActors.resize(staticNodeId + 1);
        setup->Interconnect.ProxyActors[staticNodeId] = TActorSetupCmd(
            new TNondeliveryObserver(events, done), TMailboxType::Simple, 0);
        setup->Interconnect.ProxyWrapperFactory = [&](TActorSystem* system, ui32 nodeId) {
            createdProxies.push_back(nodeId);
            return system->Register(new TNondeliveryObserver(events, done));
        };

        TActorSystem actorSystem(setup);
        actorSystem.Start();
        const auto staticProxy = actorSystem.InterconnectProxy(staticNodeId);
        const TActorId recipient(destinationNode, 0, 12345, 0);
        const TActorId sender = actorSystem.Register(new TTestActor);
        constexpr ui64 cookie = 123;
        const bool firstAccepted = actorSystem.Send(new IEventHandle(
            recipient, sender, new TEvents::TEvPing, IEventHandle::FlagTrackDelivery, cookie));
        const bool secondAccepted = actorSystem.Send(new IEventHandle(
            recipient, sender, new TEvents::TEvPing, IEventHandle::FlagTrackDelivery, cookie + 1));

        const auto dynamicProxy = actorSystem.LookupLocalService(MakeInterconnectProxyId(destinationNode));
        // Drain the receiving proxy's mailbox before inspecting the forwarded events.
        actorSystem.Send(new IEventHandle(dynamicProxy ? dynamicProxy : staticProxy, {}, new TEvents::TEvPing));
        const bool completed = done.WaitT(TDuration::Seconds(30));
        actorSystem.Stop();

        UNIT_ASSERT_C(firstAccepted && secondAccepted, "Cannot route to node " << destinationNode);
        UNIT_ASSERT_C(completed, "Proxy routing barrier was not received");
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        for (size_t i = 0; i < events.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(events[i]->GetTypeRewrite(), ui32(TEvInterconnect::EvForward));
            UNIT_ASSERT_VALUES_EQUAL(events[i]->Recipient, recipient);
            UNIT_ASSERT_VALUES_EQUAL(events[i]->Sender, sender);
            UNIT_ASSERT_VALUES_EQUAL(events[i]->Cookie, cookie + i);
            UNIT_ASSERT_VALUES_EQUAL(events[i]->Type, TEvents::TEvPing::EventType);
        }
        if (destinationNode == staticNodeId) {
            UNIT_ASSERT(createdProxies.empty());
            UNIT_ASSERT_VALUES_EQUAL(actorSystem.InterconnectProxy(destinationNode), staticProxy);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(createdProxies.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(createdProxies.front(), destinationNode);
            UNIT_ASSERT(dynamicProxy);
        }
        UNIT_ASSERT(!actorSystem.InterconnectProxy(SelfNodeId));
        UNIT_ASSERT(!actorSystem.InterconnectProxy(0));
    }

    Y_UNIT_TEST(InterconnectProxyForSparseNodeIds) {
        for (ui32 nodeId : {10000u, 2u, 10001u, 10002u}) {
            CheckInterconnectProxyRouting(nodeId);
        }
    }

    void CheckNondeliveryForward(bool serialized, bool trackDelivery, bool missingFallback) {
        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = SelfNodeId;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
        setup->Executors[0] = new TBasicExecutorPool(0, 1, 10, "basic");
        setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());

        TVector<std::unique_ptr<IEventHandle>> events;
        TManualEvent done;
        TActorSystem actorSystem(setup);
        actorSystem.Start();
        const auto observer = actorSystem.Register(new TNondeliveryObserver(events, done));
        // Unknown services fail in GenericSend, before any mailbox enqueue.
        const TActorId missing(0, TStringBuf("missing"));
        const TActorId fallback = missingFallback
            ? TActorId(0, TStringBuf("fallback")) : observer;
        const ui32 flags = IEventHandle::MakeFlags(7,
            IEventHandle::FlagForwardOnNondelivery | IEventHandle::FlagSubscribeOnSession |
            (trackDelivery ? IEventHandle::FlagTrackDelivery : 0));
        constexpr ui64 cookie = 0x123456789abcdef0ULL;
        auto traceId = NWilson::TTraceId::NewTraceId(10, 4095);
        const TString trace = traceId.GetHexFullTraceId();
        auto payload = new TEvents::TEvUndelivered(123, TEvents::TEvUndelivered::Disconnected);
        auto request = std::make_unique<IEventHandle>(missing, observer, payload,
            flags, cookie, &fallback, std::move(traceId));
        TIntrusivePtr<TEventSerializedData> buffer;
        if (serialized) {
            buffer = request->GetChainBuffer();
            request = std::make_unique<IEventHandle>(TEvents::TEvUndelivered::EventType,
                flags, missing, observer, buffer, cookie, &fallback, std::move(request->TraceId));
            UNIT_ASSERT(!request->HasEvent());
            UNIT_ASSERT(request->HasBuffer());
        }

        const bool accepted = actorSystem.Send(std::move(request));
        actorSystem.Send(new IEventHandle(observer, {}, new TEvents::TEvPing));
        const bool completed = done.WaitT(TDuration::Seconds(30));
        actorSystem.Stop();
        UNIT_ASSERT(!accepted);
        UNIT_ASSERT_C(completed, "Nondelivery routing barrier was not received");
        UNIT_ASSERT_VALUES_EQUAL(events.size(), missingFallback && !trackDelivery ? 0 : 1);
        if (events.empty()) {
            return;
        }
        const auto& received = events.front();
        UNIT_ASSERT_VALUES_EQUAL(received->Type, TEvents::TEvUndelivered::EventType);
        UNIT_ASSERT_VALUES_EQUAL(received->Recipient, observer);
        UNIT_ASSERT_VALUES_EQUAL(received->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(received->TraceId.GetHexFullTraceId(), trace);
        if (missingFallback) {
            // Forward was cleared: the second failure reports to the original
            // sender instead of bouncing the payload to the first missing target.
            UNIT_ASSERT_VALUES_EQUAL(received->Sender, fallback);
            UNIT_ASSERT_VALUES_EQUAL(received->Flags, IEventHandle::MakeFlags(7, 0));
            UNIT_ASSERT(!received->GetForwardOnNondeliveryRecipient());
            auto* notification = received->Get<TEvents::TEvUndelivered>();
            UNIT_ASSERT_VALUES_EQUAL(notification->SourceType, TEvents::TEvUndelivered::EventType);
            UNIT_ASSERT_VALUES_EQUAL(notification->Reason, TEvents::TEvUndelivered::ReasonActorUnknown);
            UNIT_ASSERT(!notification->Unsure);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(received->Sender, observer);
            UNIT_ASSERT_VALUES_EQUAL(received->GetForwardOnNondeliveryRecipient(), missing);
            UNIT_ASSERT_VALUES_EQUAL(received->Flags,
                flags & ~(IEventHandle::FlagForwardOnNondelivery | IEventHandle::FlagSubscribeOnSession));
            UNIT_ASSERT_VALUES_EQUAL(received->HasEvent(), !serialized);
            if (serialized) {
                UNIT_ASSERT_VALUES_EQUAL(received->GetChainBuffer().Get(), buffer.Get());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(received->GetBase(), payload);
            }
            auto* forwarded = received->Get<TEvents::TEvUndelivered>();
            UNIT_ASSERT_VALUES_EQUAL(forwarded->SourceType, 123);
            UNIT_ASSERT_VALUES_EQUAL(forwarded->Reason, TEvents::TEvUndelivered::Disconnected);
            UNIT_ASSERT(!forwarded->Unsure);
        }
    }

    Y_UNIT_TEST(NondeliveryForwardEvent) {
        CheckNondeliveryForward(false, false, false);
    }

    Y_UNIT_TEST(NondeliveryForwardBuffer) {
        CheckNondeliveryForward(true, false, false);
    }

    Y_UNIT_TEST(NondeliveryForwardTakesPriorityOverTracking) {
        CheckNondeliveryForward(false, true, false);
        CheckNondeliveryForward(true, true, false);
    }

    Y_UNIT_TEST(NondeliveryForwardMissingFallback) {
        CheckNondeliveryForward(false, false, true);
        CheckNondeliveryForward(true, false, true);
        CheckNondeliveryForward(false, true, true);
        CheckNondeliveryForward(true, true, true);
    }

}
