#include <ydb/library/signals/histogram.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr::NColumnShard {

TEST(TIncrementalHistogramTest, RegistersOnFirstAdd) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TIncrementalHistogram histogram("test", "Sizes", "", std::set<i64>{1, 10}, root);
    auto group = root->FindSubgroup("module_id", "test")->FindSubgroup("metric", "Sizes");
    ASSERT_TRUE(group);
    histogram.BuildGuard();
    EXPECT_FALSE(group->FindCounter("Value/(-Inf,1]"));

    {
        auto guard = histogram.BuildGuard();
        guard->Add(5, 2);
        EXPECT_EQ(group->FindCounter("Value/(-Inf,1]")->Val(), 0);
        EXPECT_EQ(group->FindCounter("Value/(1,10]")->Val(), 2);
        EXPECT_EQ(group->FindCounter("Value/(10,+Inf)")->Val(), 0);
    }
    EXPECT_EQ(group->FindCounter("Value/(1,10]")->Val(), 0);
}

TEST(TIncrementalHistogramTest, RegistersOnFirstNegativeSubtraction) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TIncrementalHistogram histogram("test", "Sizes", "", std::set<i64>{1, 10}, root);
    auto group = root->FindSubgroup("module_id", "test")->FindSubgroup("metric", "Sizes");
    {
        auto guard = histogram.BuildGuard();
        guard->Sub(5, 0);
        EXPECT_FALSE(group->FindCounter("Value/(1,10]"));

        guard->Sub(5, -1);
        auto bucket = group->FindCounter("Value/(1,10]");
        ASSERT_TRUE(bucket);
        EXPECT_EQ(bucket->Val(), 1);
    }
    EXPECT_EQ(group->FindCounter("Value/(1,10]")->Val(), 0);
}

TEST(TIncrementalHistogramTest, ZeroSubtractionChecksExistingBalance) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TIncrementalHistogram histogram("test", "Sizes", "", std::set<i64>{1, 10}, root);
    auto guard = histogram.BuildGuard();
    guard->Add(5, -1);
    EXPECT_DEATH_IF_SUPPORTED(guard->Sub(5, 0), "");
}

} // namespace NKikimr::NColumnShard
