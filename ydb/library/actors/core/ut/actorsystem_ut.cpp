#include "actorsystem.h"

#include "events.h"
#include "executor_pool_basic.h"
#include "interconnect.h"
#include "scheduler_basic.h"

#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/system/event.h>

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

    class TInterconnectProxyObserver: public TActor<TInterconnectProxyObserver> {
    public:
        TInterconnectProxyObserver(TVector<std::unique_ptr<IEventHandle>>& events, TManualEvent& done)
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
        constexpr ui32 selfNodeId = 1;
        constexpr ui32 staticNodeId = 10001;
        TVector<std::unique_ptr<IEventHandle>> events;
        TVector<ui32> createdProxies;
        TManualEvent done;

        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = selfNodeId;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[1]);
        setup->Executors[0] = new TBasicExecutorPool(0, 1, 10, "basic");
        setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());
        // Model a sparse startup nameservice table with a high maximum node ID.
        setup->Interconnect.ProxyActors.resize(staticNodeId + 1);
        setup->Interconnect.ProxyActors[staticNodeId] = TActorSetupCmd(
            new TInterconnectProxyObserver(events, done), TMailboxType::Simple, 0);
        setup->Interconnect.ProxyWrapperFactory = [&](TActorSystem* system, ui32 nodeId) {
            createdProxies.push_back(nodeId);
            return system->Register(new TInterconnectProxyObserver(events, done));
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
        UNIT_ASSERT(!actorSystem.InterconnectProxy(selfNodeId));
        UNIT_ASSERT(!actorSystem.InterconnectProxy(0));
    }

    Y_UNIT_TEST(InterconnectProxyForSparseNodeIds) {
        for (ui32 nodeId : {10000u, 2u, 10001u, 10002u}) {
            CheckInterconnectProxyRouting(nodeId);
        }
    }
}
