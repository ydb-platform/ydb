#include "test_states.h"

#include <ydb/library/signals/states.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <barrier>
#include <thread>

namespace NKikimr::NOlap::NCounters {

TEST(TStateSignalsTest, KeepsDerivativeBaselinesAndDefersCount) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    NColumnShard::TCommonCountersOwner owner("test", root);
    TStateSignalsOperator<NTest::ETestState> states(owner, "stages");
    auto group = root->FindSubgroup("module_id", "test")->FindSubgroup("states", "stages");
    ASSERT_TRUE(group);
    for (auto name : {"First", "Second", "Third", "COUNT"}) {
        auto state = group->FindSubgroup("state_id", name);
        ASSERT_TRUE(state) << name;
        for (auto signal : {"Deriviative/Add", "Deriviative/Remove", "Deriviative/Duration/Us"}) {
            auto counter = state->FindCounter(signal);
            ASSERT_TRUE(counter) << name << "/" << signal;
            EXPECT_TRUE(counter->ForDerivative());
            EXPECT_EQ(counter->Val(), 0);
        }
        EXPECT_FALSE(state->FindCounter("Value/Count")) << name;
    }

    auto second = group->FindSubgroup("state_id", "Second");
    {
        auto guard = states.BuildGuard(NTest::ETestState::First);
        guard.SetState(NTest::ETestState::Second);
        auto count = second->FindCounter("Value/Count");
        ASSERT_TRUE(count);
        EXPECT_EQ(count->Val(), 1);
    }
    EXPECT_EQ(second->FindCounter("Value/Count")->Val(), 0);
    EXPECT_EQ(second->FindCounter("Deriviative/Add")->Val(), 1);
    EXPECT_EQ(second->FindCounter("Deriviative/Remove")->Val(), 1);
    EXPECT_FALSE(group->FindSubgroup("state_id", "Third")->FindCounter("Value/Count"));
    EXPECT_FALSE(group->FindSubgroup("state_id", "COUNT")->FindCounter("Value/Count"));
}

TEST(TStateSignalsTest, ConcurrentFirstEntry) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    NColumnShard::TCommonCountersOwner owner("test", root);
    TStateSignalsOperator<NTest::ETestState> states(owner, "stages");
    auto group = root->FindSubgroup("module_id", "test")->FindSubgroup("states", "stages");
    {
        auto first = states.BuildGuard(std::nullopt);
        auto second = states.BuildGuard(std::nullopt);
        std::barrier start(2);
        std::thread worker([&] {
            start.arrive_and_wait();
            first.SetState(NTest::ETestState::First);
        });
        start.arrive_and_wait();
        second.SetState(NTest::ETestState::First);
        worker.join();

        auto state = group->FindSubgroup("state_id", "First");
        ASSERT_TRUE(state);
        EXPECT_EQ(state->FindCounter("Value/Count")->Val(), 1 + 1);
        EXPECT_EQ(state->FindCounter("Deriviative/Add")->Val(), 1 + 1);
        EXPECT_EQ(state->FindCounter("Deriviative/Remove")->Val(), 0);
    }
    auto state = group->FindSubgroup("state_id", "First");
    EXPECT_EQ(state->FindCounter("Value/Count")->Val(), 0);
    EXPECT_EQ(state->FindCounter("Deriviative/Remove")->Val(), 1 + 1);
}

} // namespace NKikimr::NOlap::NCounters
