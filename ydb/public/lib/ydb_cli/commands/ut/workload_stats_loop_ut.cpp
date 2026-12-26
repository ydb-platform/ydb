#include <ydb/public/lib/ydb_cli/commands/workload_stats_loop.h>

#include <library/cpp/testing/unittest/registar.h>

#include <vector>

namespace NYdb::NConsoleClient {

Y_UNIT_TEST_SUITE(WorkloadStatsLoop) {
    Y_UNIT_TEST(SlowOutputDoesNotDelaySubsequentWindows) {
        const auto start = TInstant::Seconds(100);
        auto now = start;
        auto lastSample = start;
        std::vector<ui32> reports;
        std::vector<ui64> waits;
        const auto last = RunWorkloadStatsLoop(start, start + TDuration::Seconds(10), TDuration::Seconds(1),
            [&](TWorkloadStatsWindow window) {
                reports.push_back(window.Index);
                const auto messages = (now - lastSample).Seconds() * 100;
                UNIT_ASSERT_VALUES_EQUAL(WorkloadRate(messages, window.Seconds), 100);
                lastSample = now;
                if (window.Index == 1) {
                    now += TDuration::Seconds(4);
                }
            },
            [&](TInstant deadline) {
                UNIT_ASSERT(deadline > now);
                waits.push_back((deadline - start).Seconds());
                now = deadline;
                return false;
            },
            nullptr, [&] { return now; });

        UNIT_ASSERT_VALUES_EQUAL(last.Index, 10);
        UNIT_ASSERT_VALUES_EQUAL(last.Seconds, 1);
        UNIT_ASSERT_VALUES_EQUAL(reports, (std::vector<ui32>{1, 5, 6, 7, 8, 9}));
        UNIT_ASSERT_VALUES_EQUAL(waits, (std::vector<ui64>{1, 6, 7, 8, 9, 10}));
    }

    Y_UNIT_TEST(SlowOutputCrossesStopTime) {
        const auto start = TInstant::Seconds(100);
        auto now = start;
        const auto last = RunWorkloadStatsLoop(start, start + TDuration::Seconds(7), TDuration::Seconds(2),
            [&](TWorkloadStatsWindow window) {
                UNIT_ASSERT_VALUES_EQUAL(window.Index, 1);
                now += TDuration::Seconds(6);
            },
            [&](TInstant deadline) {
                now = deadline;
                return false;
            },
            nullptr, [&] { return now; });

        UNIT_ASSERT_VALUES_EQUAL(last.Index, 4);
        UNIT_ASSERT_VALUES_EQUAL(last.Seconds, 5);
        UNIT_ASSERT_VALUES_EQUAL(WorkloadRate(500, last.Seconds), 100);
    }

    Y_UNIT_TEST(RateForShortSamples) {
        UNIT_ASSERT_VALUES_EQUAL(WorkloadRate(1, 1.001), 1);
        UNIT_ASSERT_VALUES_EQUAL(WorkloadRate(0.75, 0.75), 1);
        UNIT_ASSERT_VALUES_EQUAL(WorkloadRate(0, 0), 0);
    }

    Y_UNIT_TEST(WindowLongerThanRun) {
        const auto start = TInstant::Seconds(100);
        const auto stop = start + TDuration::Seconds(2);
        auto now = start;
        const auto last = RunWorkloadStatsLoop(start, stop, TDuration::Minutes(1),
            [](TWorkloadStatsWindow) { UNIT_FAIL("No complete windows"); },
            [&](TInstant deadline) {
                UNIT_ASSERT_VALUES_EQUAL(deadline, stop);
                now = deadline;
                return false;
            },
            nullptr, [&] { return now; });

        UNIT_ASSERT_VALUES_EQUAL(last.Index, 1);
        UNIT_ASSERT_VALUES_EQUAL(last.Seconds, 2);
        UNIT_ASSERT_VALUES_EQUAL(now, stop);
    }

    Y_UNIT_TEST(RejectsZeroWindow) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(ValidateWorkloadWindow(0), TMisuseException, "--window");
    }

    Y_UNIT_TEST(CompletionInterruptsLongWindow) {
        const auto start = TInstant::Seconds(100);
        bool finished = false;
        RunWorkloadStatsLoop(start, start + TDuration::Minutes(2), TDuration::Minutes(1),
            [](TWorkloadStatsWindow) { UNIT_FAIL("Reported a window after completion"); },
            [&](TInstant) {
                UNIT_ASSERT(!finished);
                finished = true;
                return true;
            },
            nullptr, [&] { return start; });

        UNIT_ASSERT(finished);
    }

    Y_UNIT_TEST(WorkerErrorInterruptsLongWindow) {
        auto now = TInstant::Seconds(100);
        std::atomic_bool error = false;
        RunWorkloadStatsLoop(now, now + TDuration::Minutes(2), TDuration::Minutes(1),
            [](TWorkloadStatsWindow) { UNIT_FAIL("Reported a window after an error"); },
            [&](TInstant deadline) {
                UNIT_ASSERT(deadline > now && deadline - now < TDuration::Seconds(1));
                now = deadline;
                error = true;
                return false;
            },
            &error, [&] { return now; });

        UNIT_ASSERT(error.load());
    }
}

} // namespace NYdb::NConsoleClient
