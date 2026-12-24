#include <ydb/public/lib/ydb_cli/commands/workload_stats_loop.h>

#include <library/cpp/testing/unittest/registar.h>

#include <vector>

namespace NYdb::NConsoleClient {

Y_UNIT_TEST_SUITE(WorkloadStatsLoop) {
    Y_UNIT_TEST(SlowOutputDoesNotDelaySubsequentWindows) {
        const auto start = TInstant::Seconds(100);
        auto now = start;
        std::vector<ui64> reports;
        std::vector<ui64> waits;
        const auto next = RunWorkloadStatsLoop(start, start + TDuration::Seconds(10), TDuration::Seconds(1),
            [&](ui32 window) {
                reports.push_back((now - start).Seconds());
                if (window == 1) {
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

        UNIT_ASSERT_VALUES_EQUAL(next, 10);
        UNIT_ASSERT_VALUES_EQUAL(reports, (std::vector<ui64>{1, 5, 5, 5, 5, 6, 7, 8, 9}));
        UNIT_ASSERT_VALUES_EQUAL(waits, (std::vector<ui64>{1, 6, 7, 8, 9, 10}));
    }

    Y_UNIT_TEST(WindowLongerThanRun) {
        const auto start = TInstant::Seconds(100);
        const auto stop = start + TDuration::Seconds(2);
        auto now = start;
        const auto next = RunWorkloadStatsLoop(start, stop, TDuration::Minutes(1),
            [](ui32) { UNIT_FAIL("No complete windows"); },
            [&](TInstant deadline) {
                UNIT_ASSERT_VALUES_EQUAL(deadline, stop);
                now = deadline;
                return false;
            },
            nullptr, [&] { return now; });

        UNIT_ASSERT_VALUES_EQUAL(next, 1);
        UNIT_ASSERT_VALUES_EQUAL(now, stop);
    }

    Y_UNIT_TEST(RejectsZeroWindow) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(ValidateWorkloadWindow(0), TMisuseException, "--window");
    }

    Y_UNIT_TEST(CompletionInterruptsLongWindow) {
        const auto start = TInstant::Seconds(100);
        bool finished = false;
        RunWorkloadStatsLoop(start, start + TDuration::Minutes(2), TDuration::Minutes(1),
            [](ui32) { UNIT_FAIL("Reported a window after completion"); },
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
            [](ui32) { UNIT_FAIL("Reported a window after an error"); },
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
