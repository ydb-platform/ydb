#include "test_states.h"

#include <ydb/library/signals/states.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr::NOlap::NCounters {

TEST(TStateSignalsTest, RegistersEnteredStatesOnly) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    NColumnShard::TCommonCountersOwner owner("test", root);
    TStateSignalsOperator<NTest::ETestState> states(owner, "stages");
    {
        auto guard = states.BuildGuard(NTest::ETestState::First);
        guard.SetState(NTest::ETestState::Second);
    }
    auto group = root->FindSubgroup("module_id", "test")->FindSubgroup("states", "stages");
    ASSERT_TRUE(group);
    EXPECT_TRUE(group->FindSubgroup("state_id", "First"));
    EXPECT_EQ(group->FindSubgroup("state_id", "Second")->FindCounter("Value/Count")->Val(), 0);
    EXPECT_FALSE(group->FindSubgroup("state_id", "Third"));
    EXPECT_FALSE(group->FindSubgroup("state_id", "COUNT"));
}

} // namespace NKikimr::NOlap::NCounters
