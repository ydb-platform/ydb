#include "blobstorage_replbroker.h"

#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/vector.h>

namespace NKikimr {
namespace {

TActorId StartReplBroker(TTestActorRuntime& runtime) {
    runtime.Initialize(TAppPrepare().Unwrap());
    const TActorId brokerId = runtime.Register(CreateReplBrokerActor(1_GB));
    runtime.DispatchEvents();
    return brokerId;
}

void Query(TTestActorRuntime& runtime, const TActorId& brokerId, const TActorId& clientId, ui32 pdiskId,
        TReplTokenPriority priority, bool supportsYield = true) {
    runtime.Send(brokerId, clientId, NActors::NewEvent<TEvQueryReplToken>(pdiskId, priority, supportsYield));
}

void Release(TTestActorRuntime& runtime, const TActorId& brokerId, const TActorId& clientId) {
    runtime.Send(brokerId, clientId, NActors::NewEvent<TEvReleaseReplToken>());
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TReplBrokerPriority) {
    Y_UNIT_TEST(CriticalRequestPrecedesNormalWaiter) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId normal = runtime.AllocateEdgeActor();
        const TActorId critical = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 2);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, normal, 1, 2);
        Query(runtime, brokerId, critical, 1, 1);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(critical);
        Release(runtime, brokerId, critical);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(normal);
    }

    Y_UNIT_TEST(YieldCapabilityBelongsToHolder) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId critical = runtime.AllocateEdgeActor();

        // SupportsYield is a capability of a client while that client holds the token. It tells the broker whether
        // TEvYieldReplToken is part of the holder's protocol. The flag of a waiting request has no bearing on whether
        // the current holder can yield: it only becomes relevant after that waiting request is granted the token.
        //
        // Consequently, a yield-capable holder must be asked to yield to a higher-priority waiter even when the waiter
        // itself does not support yielding. Using the incoming waiter's SupportsYield value to make this decision would
        // suppress the yield below and leave the critical request blocked until the holder releases the token normally.
        Query(runtime, brokerId, holder, 1, 2, true);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);

        Query(runtime, brokerId, critical, 1, 1, false);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder, TDuration::Seconds(5));

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(critical);
    }

    Y_UNIT_TEST(PriorityUpdateReordersWaitingRequest) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId first = runtime.AllocateEdgeActor();
        const TActorId promoted = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 2);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, first, 1, 2);
        Query(runtime, brokerId, promoted, 1, 3);
        runtime.Send(brokerId, promoted, NActors::NewEvent<TEvUpdateReplTokenPriority>(1));
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(promoted);
        Release(runtime, brokerId, promoted);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(first);
    }

    Y_UNIT_TEST(PriorityChangeDuringPendingYieldMakesProgressAfterStaleHandoff) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId waiter = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 2);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, waiter, 1, 1);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);

        // A yield request is advisory until the holder reaches a safe boundary. If the holder becomes more urgent in
        // the meantime, the deliberately simple Release + Query protocol may still grant the token to the old waiter.
        // The fresh request must use the latest priority, preempt a yield-capable waiter, and eventually make progress;
        // the stale handoff must neither leak nor duplicate the token.
        runtime.Send(brokerId, holder, NActors::NewEvent<TEvUpdateReplTokenPriority>(0));
        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(waiter);

        Query(runtime, brokerId, holder, 1, 0);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(waiter);

        Release(runtime, brokerId, waiter);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Release(runtime, brokerId, holder);
    }

    Y_UNIT_TEST(RuntimeFlagUpdateCancelsPendingYield) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId waiter = runtime.AllocateEdgeActor();
        const TActorId urgent = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 2, true);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, waiter, 1, 1, true);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);

        // Disabling the feature on an outstanding request must cancel the broker's pending advisory yield. Re-enabling
        // it with an urgent waiter present must produce a new event; if the old YieldRequested state were retained, the
        // broker would incorrectly suppress this request.
        runtime.Send(brokerId, holder, NActors::NewEvent<TEvUpdateReplTokenPriority>(2, false));
        Query(runtime, brokerId, urgent, 1, 0, true);
        runtime.Send(brokerId, holder, NActors::NewEvent<TEvUpdateReplTokenPriority>(2, true));
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(urgent);
        Release(runtime, brokerId, urgent);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(waiter);
        Release(runtime, brokerId, waiter);
    }

    Y_UNIT_TEST(StaleHandoffToNonYieldingWaiterMakesProgressOnNormalRelease) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId trigger = runtime.AllocateEdgeActor();
        const TActorId nonYielding = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 2, true);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, trigger, 1, 1, true);
        runtime.GrabEdgeEventRethrow<TEvYieldReplToken>(holder);
        Query(runtime, brokerId, nonYielding, 1, DefaultReplTokenPriority, false);

        // The waiter that caused the advisory yield may disappear before the holder reaches its boundary. If the
        // remaining stale winner does not support Yield, the now-urgent former holder waits for its normal Release.
        // This is a fairness delay, not a token leak: both requests must still make progress in ownership order.
        Release(runtime, brokerId, trigger);
        runtime.Send(brokerId, holder, NActors::NewEvent<TEvUpdateReplTokenPriority>(0));
        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(nonYielding);
        Query(runtime, brokerId, holder, 1, 0, true);

        Release(runtime, brokerId, nonYielding);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Release(runtime, brokerId, holder);
    }

    Y_UNIT_TEST(EqualPriorityPreservesFifo) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId first = runtime.AllocateEdgeActor();
        const TActorId second = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, 1);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, first, 1, 1);
        Query(runtime, brokerId, second, 1, 1);

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(first);
        Release(runtime, brokerId, first);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(second);
    }

    Y_UNIT_TEST(YieldCapabilityUpdatePreservesFifo) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        const TActorId first = runtime.AllocateEdgeActor();
        const TActorId second = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, holder, 1, DefaultReplTokenPriority, false);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        Query(runtime, brokerId, first, 1, DefaultReplTokenPriority, false);
        Query(runtime, brokerId, second, 1, DefaultReplTokenPriority, false);
        runtime.Send(brokerId, first, NActors::NewEvent<TEvUpdateReplTokenPriority>(DefaultReplTokenPriority, true));

        Release(runtime, brokerId, holder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(first, TDuration::Seconds(5));
        Release(runtime, brokerId, first);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(second, TDuration::Seconds(5));
        Release(runtime, brokerId, second);
    }

    Y_UNIT_TEST(ArbitraryWaitingRequestsCanBeRemovedWithoutBreakingFifo) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId holder = runtime.AllocateEdgeActor();
        TVector<TActorId> waiters;
        constexpr ui32 NumWaiters = 256;

        Query(runtime, brokerId, holder, 1, 1, false);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(holder);
        for (ui32 i = 0; i != NumWaiters; ++i) {
            waiters.push_back(runtime.AllocateEdgeActor());
            Query(runtime, brokerId, waiters.back(), 1, 1, false);
        }

        // A runtime flag update can withdraw requests in any order. Each removal must affect exactly that waiter and
        // must not disturb FIFO order among the remaining requests. This also exercises the per-request queue position
        // used to avoid a linear scan of the priority bucket for every cancellation.
        for (ui32 i = 1; i < NumWaiters; i += 2) {
            Release(runtime, brokerId, waiters[i]);
        }

        Release(runtime, brokerId, holder);
        for (ui32 i = 0; i < NumWaiters; i += 2) {
            runtime.GrabEdgeEventRethrow<TEvReplToken>(waiters[i]);
            Release(runtime, brokerId, waiters[i]);
        }
    }

    Y_UNIT_TEST(QueuesForDifferentPDisksAreIndependent) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId first = runtime.AllocateEdgeActor();
        const TActorId second = runtime.AllocateEdgeActor();

        Query(runtime, brokerId, first, 1, 2);
        Query(runtime, brokerId, second, 2, 2);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(first);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(second);
    }

    Y_UNIT_TEST(LegacyHolderIsNotAskedToYield) {
        TTestActorRuntime runtime;
        const TActorId brokerId = StartReplBroker(runtime);
        const TActorId legacyHolder = runtime.AllocateEdgeActor();
        const TActorId critical = runtime.AllocateEdgeActor();
        ui32 yieldRequests = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvYieldReplToken
                    && ev->GetRecipientRewrite() == legacyHolder) {
                ++yieldRequests;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Query(runtime, brokerId, legacyHolder, 1, DefaultReplTokenPriority, false);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(legacyHolder);
        Query(runtime, brokerId, critical, 1, 1);

        Release(runtime, brokerId, legacyHolder);
        runtime.GrabEdgeEventRethrow<TEvReplToken>(critical);
        UNIT_ASSERT_VALUES_EQUAL(yieldRequests, 0);
    }
}

} // namespace NKikimr
