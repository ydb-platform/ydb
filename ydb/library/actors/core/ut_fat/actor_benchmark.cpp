#include "actor_benchmark_helper.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/cast.h>
#include <util/string/split.h>
#include <util/generic/vector.h>
#include <util/system/yassert.h>

#include <chrono>
#include <cstdlib>
#include <future>

using namespace NActors;
using namespace NActors::NTests;


struct THeavyActorBenchmarkSettings : TActorBenchmarkSettings {
    static constexpr ui32 TotalEventsAmountPerThread = 1'000'000;

    static constexpr auto MailboxTypes = {
        TMailboxType::HTSwap,
    };
};


Y_UNIT_TEST_SUITE(HeavyActorBenchmark) {

    using TActorBenchmark = ::NActors::NTests::TActorBenchmark<THeavyActorBenchmarkSettings>;
    using TSettings = TActorBenchmark::TSettings;

    Y_UNIT_TEST(StarFollowerBudgets) {
        ui64 sum = 0;
        for (ui32 i = 0; i < 10; ++i) {
            ui64 budget = TActorBenchmark::StarFollowerBudget(166, 10, i);
            UNIT_ASSERT_VALUES_EQUAL(budget, i < 6 ? 17u : 16u);
            UNIT_ASSERT_VALUES_EQUAL(TActorBenchmark::StarFollowerBudget(160, 10, i), 16u);
            UNIT_ASSERT_VALUES_EQUAL(TActorBenchmark::StarFollowerBudget(3, 10, i), i < 3 ? 1u : 0u);
            sum += budget;
        }
        UNIT_ASSERT_VALUES_EQUAL(sum, 166u);
    }

    SIMPLE_UNIT_FORKED_TEST(StarFiniteWorkloadCompletes) {
        using TSmallBenchmark = ::NActors::NTests::TActorBenchmark<>;
        // 1,000 events / 3 stars / 2 directions = 166 messages per leader.
        // Exercise both uneven quotas and a leader that sends its entire budget at startup.
        for (ui32 followers : {10u, 167u}) {
            auto run = std::async(std::launch::async, [followers] {
                return TSmallBenchmark::BenchStarContentedThreads(1, 3, TSmallBenchmark::EPoolType::Basic,
                    ESendingType::Common, TDuration::Zero(), followers);
            });
            // Fail the isolated process: unwinding here would join the stuck async task.
            Y_ABORT_UNLESS(run.wait_for(std::chrono::seconds(30)) == std::future_status::ready,
                "Finite star benchmark timed out (166 messages, %u followers)", followers);
            const auto result = run.get();
            // Count all events at each leader: 166 sends plus one receive for every
            // send after bootstrap. With 167 followers all 166 sends are initial pings.
            const ui64 perLeader = followers == 167 ? 166 : 166 + (166 - 10);
            UNIT_ASSERT_VALUES_EQUAL(result.SentEvents, 3 * perLeader);
            UNIT_ASSERT_VALUES_EQUAL(result.MinPairSentEvents, perLeader);
            UNIT_ASSERT_VALUES_EQUAL(result.MaxPairSentEvents, perLeader);
            UNIT_ASSERT(result.ElapsedTime > 0);
        }
    }

    Y_UNIT_TEST(SendActivateReceiveCSVManual) {
        if (const char* testMode = getenv("ACTORSYSTEM_TEST_MODE"); !testMode || TString(testMode) != "manual") {
            return;
        }

        std::vector<ui32> threadsList;
        std::vector<ui32> actorPairsList;
        std::vector<ui32> inflights;
        TDuration duration = TDuration::Seconds(1);

        auto parseUintList = [](const char* envVar) -> std::vector<ui32> {
            std::vector<ui32> result;
            if (const char* envValue = getenv(envVar)) {
                TVector<TString> parts;
                Split(TString(envValue), ",", parts);
                for (const auto& part : parts) {
                    result.push_back(FromString<ui32>(part));
                }
            }
            return result;
        };

        threadsList = parseUintList("ACTORSYSTEM_THREADS");
        actorPairsList = parseUintList("ACTORSYSTEM_ACTOR_PAIRS");
        inflights = parseUintList("ACTORSYSTEM_INFLIGHTS");

        if (const char* durationStr = getenv("ACTORSYSTEM_DURATION")) {
            duration = TDuration::Seconds(FromString<ui64>(durationStr));
        }

        TActorBenchmark::RunSendActivateReceiveCSV(threadsList, actorPairsList, inflights, duration, 1);
    }

    Y_UNIT_TEST(StarSendActivateReceiveCSVManual) {
        if (const char* testMode = getenv("ACTORSYSTEM_TEST_MODE"); !testMode || TString(testMode) != "manual") {
            return;
        }

        std::vector<ui32> threadsList;
        std::vector<ui32> actorPairsList;
        std::vector<ui32> starsList;
        TDuration duration = TDuration::Seconds(1);

        auto parseUintList = [](const char* envVar) -> std::vector<ui32> {
            std::vector<ui32> result;
            if (const char* envValue = getenv(envVar)) {
                TVector<TString> parts;
                Split(TString(envValue), ",", parts);
                for (const auto& part : parts) {
                    result.push_back(FromString<ui32>(part));
                }
            }
            return result;
        };

        threadsList = parseUintList("ACTORSYSTEM_THREADS");
        actorPairsList = parseUintList("ACTORSYSTEM_ACTOR_PAIRS");
        starsList = parseUintList("ACTORSYSTEM_STARS");

        if (const char* durationStr = getenv("ACTORSYSTEM_DURATION")) {
            duration = TDuration::Seconds(FromString<ui64>(durationStr));
        }

        TActorBenchmark::RunStarSendActivateReceiveCSV(threadsList, actorPairsList, starsList, duration, 1);
    }

    Y_UNIT_TEST(SendActivateReceiveCSV) {
        std::vector<ui32> threadsList;
        for (ui32 threads = 1; threads <= 8; threads++) {
            threadsList.push_back(threads);
        }
        std::vector<ui32> actorPairsList = {512};
        TActorBenchmark::RunSendActivateReceiveCSV(threadsList, actorPairsList, {1}, TDuration::Seconds(1));
    }

}
