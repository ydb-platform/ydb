#include "actor_benchmark_helper.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/cast.h>
#include <util/string/split.h>
#include <util/generic/vector.h>
#include <cstdlib>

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

    Y_UNIT_TEST(FiniteStarWithUnevenEventBudget) {
        using TBenchmark = ::NActors::NTests::TActorBenchmark<>;
        // 500 outgoing messages across three followers, in finite mode.
        const auto result = TBenchmark::BenchStarContentedThreads(1, 1, TBenchmark::EPoolType::Basic,
            ESendingType::Common, TDuration::Zero(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.SentEvents, 500 + 497);
    }

    Y_UNIT_TEST(FiniteStarFinishesWhenBootstrapSpendsBudget) {
        using TBenchmark = ::NActors::NTests::TActorBenchmark<>;
        const ui32 fanout = TActorBenchmarkSettings::TotalEventsAmountPerThread / 2 + 1;
        const auto result = TBenchmark::BenchStarContentedThreads(1, 1, TBenchmark::EPoolType::Basic,
            ESendingType::Common, TDuration::Zero(), fanout);
        UNIT_ASSERT_VALUES_EQUAL(result.SentEvents, fanout - 1);
    }

    Y_UNIT_TEST(FiniteStarCountsEveryShortLeader) {
        using TBenchmark = ::NActors::NTests::TActorBenchmark<>;
        const auto result = TBenchmark::BenchStarContentedThreads(2, 100, TBenchmark::EPoolType::Basic,
            ESendingType::Common, TDuration::Zero(), 3);
        // Each leader sends ten pings and processes seven replies before it stops.
        UNIT_ASSERT_VALUES_EQUAL(result.MinPairSentEvents, 17);
        UNIT_ASSERT_VALUES_EQUAL(result.MaxPairSentEvents, 17);
        UNIT_ASSERT_VALUES_EQUAL(result.SentEvents, 1700);
        UNIT_ASSERT(result.ElapsedTime > 0);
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
