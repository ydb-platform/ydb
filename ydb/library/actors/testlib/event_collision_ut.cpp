#include "test_runtime.h"

#include <library/cpp/testing/unittest/registar.h>

using namespace NActors;

namespace {

struct TEvSmall : TEventLocal<TEvSmall, EventSpaceBegin(TEvents::ES_PRIVATE)> {
};

struct TEvLarge : TEventLocal<TEvLarge, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    ui64 Value;
    explicit TEvLarge(ui64 value) : Value(value) {}
};

} // namespace

Y_UNIT_TEST_SUITE(TestRuntimeEventCollision) {
    Y_UNIT_TEST(GrabEdgeEventIfWithHandleSkipsOtherClass) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(edge, edge, NActors::NewEvent<TEvSmall>()));
        runtime.Send(IEventHandle::Create(edge, edge, NActors::NewEvent<TEvLarge>(42)));

        TAutoPtr<IEventHandle> handle;
        ui32 calls = 0;
        auto* ev = runtime.GrabEdgeEventIf<TEvLarge>(handle, [&](const TEvLarge& ev) {
            ++calls;
            return ev.Value == 42;
        });
        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->Value, 42);
        UNIT_ASSERT_VALUES_EQUAL(calls, 1);
    }

    Y_UNIT_TEST(GrabEdgeEventIfWithPtrSkipsOtherClass) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(edge, edge, NActors::NewEvent<TEvSmall>()));
        runtime.Send(IEventHandle::Create(edge, edge, NActors::NewEvent<TEvLarge>(42)));

        ui32 calls = 0;
        auto ev = runtime.GrabEdgeEventIf<TEvLarge>(edge, [&](const TEvLarge::TPtr& ev) {
            ++calls;
            return ev->Get()->Value == 42;
        });
        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(calls, 1);
    }
}
