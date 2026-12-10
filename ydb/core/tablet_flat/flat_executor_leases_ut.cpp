#include <ydb/core/tablet_flat/test/libs/exec/leases.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NTabletFlatExecutor {

Y_UNIT_TEST_SUITE(TFlatExecutorLeases) {

    using namespace NTest;

    void DoBasics(bool deliverDropLease, bool enableInitialLease, bool sleepAfterInitialWrite = false) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::TABLET_MAIN, NActors::NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        const ui64 tabletId = TTestTxConfig::TxTablet0;

        auto instance1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [enableInitialLease](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TLeasesTablet(tablet, info, enableInitialLease);
            });
        runtime.EnableScheduleForActor(instance1);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvRestored, 1));
            runtime.DispatchEvents(options);
        }

        auto sender = runtime.AllocateEdgeActor(0);
        auto pipe1 = runtime.ConnectToPipe(tabletId, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        runtime.SendToPipe(pipe1, sender, new TEvLeasesTablet::TEvWrite(1, 11));
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvWriteAck>(sender);
        }

        if (sleepAfterInitialWrite) {
            runtime.SimulateSleep(TDuration::Seconds(5));
        }

        runtime.SendToPipe(pipe1, sender, new TEvLeasesTablet::TEvRead(1));
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvReadResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Value, 11u);
        }

        bool blockDropLease = true;
        TVector<THolder<IEventHandle>> dropLeaseMsgs;
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            switch (ev->GetTypeRewrite()) {
                case TEvTablet::TEvDropLease::EventType:
                    if (blockDropLease) {
                        dropLeaseMsgs.emplace_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                case TEvTablet::TEvDemoted::EventType:
                    // Block guardian from telling tablet about a new generation
                    return TTestActorRuntime::EEventAction::DROP;
                case TEvStateStorage::TEvReplicaLeaderDemoted::EventType:
                    // Block replica from telling tablet about a new generation
                    return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        auto prevObserver = runtime.SetObserverFunc(observerFunc);

        auto instance2 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [enableInitialLease](const TActorId & tablet, TTabletStorageInfo* info) {
                return new TLeasesTablet(tablet, info, enableInitialLease);
            },
            /* node index */ 1);
        runtime.EnableScheduleForActor(instance2);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvRestored, 1));
            runtime.DispatchEvents(options);
        }

        // After the new tablet is restored, we should still be able to read from the old tablet for a while
        runtime.SendToPipe(pipe1, sender, new TEvLeasesTablet::TEvRead(1));
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvReadResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Value, 11u);
        }

        auto waitFor = [&](const auto& condition, const TString& description) {
            if (!condition()) {
                Cerr << "... waiting for " << description << Endl;
                TDispatchOptions options;
                options.CustomFinalCondition = [&]() {
                    return condition();
                };
                runtime.DispatchEvents(options);
                UNIT_ASSERT_C(condition(), "... failed to wait for " << description);
            }
        };

        waitFor([&]{ return dropLeaseMsgs.size() == 1; }, "drop lease message");

        // We expect the new tablet to send a drop lease message, but the old tablet must still be readable, because it didn't receive it yet
        runtime.SendToPipe(pipe1, sender, new TEvLeasesTablet::TEvRead(1));
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvReadResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Value, 11u);
        }

        if (deliverDropLease) {
            blockDropLease = false;
            for (auto& ev : dropLeaseMsgs) {
                runtime.Send(ev.Release(), 0, true);
            }
            dropLeaseMsgs.clear();
        }

        auto sender2 = runtime.AllocateEdgeActor(1);
        auto pipe2 = runtime.ConnectToPipe(tabletId, sender2, 1, NTabletPipe::TClientRetryPolicy::WithRetries());
        runtime.SendToPipe(pipe2, sender2, new TEvLeasesTablet::TEvRead(1), 1);
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvReadResult>(sender2);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Value, 11u);
        }

        runtime.SendToPipe(pipe1, sender, new TEvLeasesTablet::TEvRead(1));
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLeasesTablet::TEvReadResult>(sender, TDuration::Seconds(1));
            UNIT_ASSERT(!ev);
        }
    }

    Y_UNIT_TEST(Basics) {
        DoBasics(true, false);
    }

    Y_UNIT_TEST(BasicsLeaseTimeout) {
        DoBasics(false, false);
    }

    Y_UNIT_TEST(BasicsInitialLease) {
        DoBasics(true, true);
    }

    Y_UNIT_TEST(BasicsInitialLeaseTimeout) {
        DoBasics(false, true);
    }

    Y_UNIT_TEST(BasicsInitialLeaseSleep) {
        DoBasics(true, true, true);
    }

    Y_UNIT_TEST(BasicsInitialLeaseSleepTimeout) {
        DoBasics(false, true, true);
    }
}

} // namespace NKikimr::NTabletFlatExecutor
