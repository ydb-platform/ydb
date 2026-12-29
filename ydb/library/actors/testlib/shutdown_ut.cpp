#include "test_runtime.h"

#include <library/cpp/testing/unittest/registar.h>

using namespace NActors;

namespace {
    class TShutdownRuntime : public TTestActorRuntimeBase {
    public:
        using TTestActorRuntimeBase::CleanupNodes;
    };

    class TSendOnShutdown : public TActor<TSendOnShutdown> {
    public:
        TSendOnShutdown(TActorSystem& system, TActorId recipient)
            : TActor(&TThis::StateWork)
            , System(system)
            , Recipient(recipient)
        {}

        ~TSendOnShutdown() override {
            // Reproduce a late worker send while the mailbox table is being cleaned up.
            System.Send(IEventHandle::CreateUnique(Recipient, SelfId(), NewEvent<TEvents::TEvPing>()));
        }

    private:
        void StateWork(TAutoPtr<IEventHandle>&) {}

        TActorSystem& System;
        const TActorId Recipient;
    };
}

Y_UNIT_TEST_SUITE(TestRuntimeShutdown) {
    Y_UNIT_TEST(DropsSendsDuringMailboxCleanup) {
        TShutdownRuntime runtime;
        runtime.Initialize();
        TActorSystem& system = *runtime.GetActorSystem(0);
        const TActorId edge = runtime.AllocateEdgeActor();
        const TActorId sender = runtime.Register(new TSendOnShutdown(system, edge));

        system.Send(IEventHandle::CreateUnique(edge, sender, NewEvent<TEvents::TEvPing>()));
        UNIT_ASSERT_VALUES_EQUAL(runtime.CaptureMailboxEvents(edge.Hint(), edge.NodeId()).size(), 1);

        runtime.CleanupNodes();
        UNIT_ASSERT(runtime.CaptureMailboxEvents(edge.Hint(), edge.NodeId()).empty());
    }
}
