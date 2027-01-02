#include "request_tracker.h"

#include "counters.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

#include <atomic>
#include <thread>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

TRequestTrackerCounters MakeCounters()
{
    return CreateDataCountersStub().Tracker;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRequestTrackerTest)
{
    Y_UNIT_TEST(FailedByteReservationReleasesRequestSlot)
    {
        TDataConfig config;
        config.MaxInflightRequests = 1;
        config.MaxInflightBytes = 16;
        auto tracker =
            std::make_shared<TRequestTracker>(config, MakeCounters());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            tracker->Acquire(17).GetError().GetCode());
        auto reservation = tracker->Acquire(16);
        UNIT_ASSERT(!HasError(reservation.GetError()));
        UNIT_ASSERT(!HasError(tracker->CheckRunning()));
        reservation.ExtractResult().reset();
        tracker->Stop();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, tracker->CheckRunning().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            tracker->Acquire(0).GetError().GetCode());
    }

    Y_UNIT_TEST(ConcurrentReservationsRespectLimitsAndReleaseBudget)
    {
        TDataConfig config;
        config.MaxInflightRequests = 4;
        config.MaxInflightBytes = 4;
        auto tracker =
            std::make_shared<TRequestTracker>(config, MakeCounters());
        std::atomic<unsigned> active = 0;
        std::atomic<bool> failed = false;
        TVector<std::thread> threads;
        threads.reserve(8);
        for (unsigned i = 0; i < 8; ++i) {
            threads.emplace_back(
                [&]
                {
                    for (unsigned j = 0; j < 1000; ++j) {
                        auto result = tracker->Acquire(1);
                        if (HasError(result.GetError())) {
                            if (result.GetError().GetCode() != E_REJECTED) {
                                failed = true;
                            }
                            continue;
                        }
                        if (active.fetch_add(1) >= 4) {
                            failed = true;
                        }
                        std::this_thread::yield();
                        active.fetch_sub(1);
                    }
                });
        }
        for (auto& thread: threads) {
            thread.join();
        }
        UNIT_ASSERT(!failed.load());
        auto fullBudget = tracker->Acquire(4);
        UNIT_ASSERT(!HasError(fullBudget.GetError()));
        fullBudget.ExtractResult().reset();
        tracker->Stop();
    }

    Y_UNIT_TEST(ConcurrentAdmissionAndStop)
    {
        for (unsigned i = 0; i < 100; ++i) {
            auto tracker = std::make_shared<TRequestTracker>(
                TDataConfig{},
                MakeCounters());
            std::atomic<bool> start = false;
            std::atomic<bool> failed = false;
            TVector<std::thread> workers;
            workers.reserve(2);
            for (unsigned worker = 0; worker < 2; ++worker) {
                workers.emplace_back(
                    [&]
                    {
                        while (!start.load()) {
                            std::this_thread::yield();
                        }
                        for (unsigned request = 0; request < 32; ++request) {
                            auto result = tracker->Acquire(1);
                            if (HasError(result.GetError()) &&
                                result.GetError().GetCode() != E_REJECTED)
                            {
                                failed = true;
                            }
                        }
                    });
            }
            start = true;
            tracker->Stop();
            for (auto& worker: workers) {
                worker.join();
            }
            UNIT_ASSERT(!failed.load());
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                tracker->Acquire(0).GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ConcurrentStopAndLastRelease)
    {
        for (unsigned i = 0; i < 100; ++i) {
            auto tracker = std::make_shared<TRequestTracker>(
                TDataConfig{},
                MakeCounters());
            auto reservation = tracker->Acquire(1).ExtractResult();
            std::atomic<bool> start = false;
            std::thread stopping(
                [&]
                {
                    while (!start.load()) {
                        std::this_thread::yield();
                    }
                    tracker->RequestStop();
                });
            std::thread releasing(
                [&]
                {
                    start = true;
                    reservation.reset();
                });
            tracker->RequestStop();
            releasing.join();
            stopping.join();
            tracker->Stop();
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                tracker->Acquire(0).GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ReportsTrackerCounters)
    {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TDataConfig config;
        config.MaxInflightRequests = 1;
        config.MaxInflightBytes = 32;
        auto tracker = std::make_shared<TRequestTracker>(
            config,
            MakeOutgoingDataCounters(counters).Tracker);
        const auto inflightRequests =
            counters->GetCounter("OutgoingInflightRequests", false);
        const auto inflightBytes =
            counters->GetCounter("OutgoingInflightBytes", false);
        const auto admissionLimit =
            counters->GetCounter("OutgoingAdmissionLimitReached", true);
        const auto byteBudget =
            counters->GetCounter("OutgoingByteBudgetExceeded", true);

        auto rejected = tracker->Acquire(33);
        UNIT_ASSERT(HasError(rejected.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, byteBudget->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, inflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, inflightBytes->Val());

        auto acquired = tracker->Acquire(16);
        UNIT_ASSERT(!HasError(acquired.GetError()));
        auto reservation = acquired.ExtractResult();
        UNIT_ASSERT_VALUES_EQUAL(1, inflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(16, inflightBytes->Val());

        auto extra = tracker->Acquire(0);
        UNIT_ASSERT(HasError(extra.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, admissionLimit->Val());

        UNIT_ASSERT(!HasError(reservation->ReserveBytes(8)));
        UNIT_ASSERT_VALUES_EQUAL(24, inflightBytes->Val());

        reservation.reset();
        UNIT_ASSERT_VALUES_EQUAL(0, inflightRequests->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, inflightBytes->Val());
        tracker->Stop();
    }
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
