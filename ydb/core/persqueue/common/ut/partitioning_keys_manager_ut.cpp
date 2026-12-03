#include <ydb/core/persqueue/common/partitioning_keys_manager.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

Y_UNIT_TEST_SUITE(TPartitioningKeysManagerCommonTest) {

Y_UNIT_TEST(MedianEmptyAndSingle) {
    TPartitioningKeysManager m(1, TDuration::Hours(1));
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(m.GetMedianKey()), 0u);

    m.Add(42, 16);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(m.GetMedianKey()), 42u);
}

Y_UNIT_TEST(ExplicitTimeAndExpiry) {
    TPartitioningKeysManager m(2, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 16, t0);
    m.Add(20, 16, t0 + TDuration::Seconds(1));
    UNIT_ASSERT(m.MoreThanOneKey(t0));
    UNIT_ASSERT(!m.MoreThanOneKey(t0 + TDuration::Hours(1)));

    TPartitioningKeysManager expired(1, TDuration::Seconds(1));
    expired.Add(7, 16, t0 - TDuration::Hours(1));
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(expired.GetMedianKey()), 0u);
}

Y_UNIT_TEST(MergeIntoEmpty) {
    TPartitioningKeysManager lhs(2, TDuration::Seconds(4));
    TPartitioningKeysManager rhs(2, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    rhs.Add(11, 16, t0);
    lhs.Merge(rhs);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(lhs.GetMedianKey()), 11u);
}

Y_UNIT_TEST(MergeSkipsOlderLocalSketches) {
    const TDuration window = TDuration::Seconds(4);
    TPartitioningKeysManager lhs(2, window);
    TPartitioningKeysManager rhs(2, window);
    const TInstant t0 = TInstant::Now();
    lhs.Add(1, 16, t0);
    UNIT_ASSERT(!lhs.MoreThanOneKey(t0));
    rhs.Add(50, 16, t0 + TDuration::Seconds(5));
    lhs.Merge(rhs);
    UNIT_ASSERT(lhs.MoreThanOneKey(t0));
    UNIT_ASSERT(lhs.GetMedianKey() != 0);
}

Y_UNIT_TEST(MergeAlignsToExistingSketch) {
    const TDuration window = TDuration::Seconds(4);
    TPartitioningKeysManager lhs(2, window);
    TPartitioningKeysManager rhs(2, window);
    const TInstant t0 = TInstant::Now();
    lhs.Add(1, 16, t0);
    UNIT_ASSERT(!lhs.MoreThanOneKey(t0));
    rhs.Add(3, 16, t0);
    lhs.Merge(rhs);
    UNIT_ASSERT(lhs.MoreThanOneKey(t0));
}

Y_UNIT_TEST(CreatesNewSketchWhenWindowAdvances) {
    TPartitioningKeysManager m(2, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(1, 16, t0);
    m.Add(2, 16, t0 + TDuration::Seconds(2));
    m.Add(3, 16, t0 + TDuration::Seconds(3));
    UNIT_ASSERT(m.GetMedianKey() != 0);
}

Y_UNIT_TEST(ShouldReturnMedianKeyWhenKeysAreInsideWindow) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(7, 16, t0);
    m.Add(9, 32, t0);

    // when
    const auto median = m.GetMedianKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(median), 9u);
}

Y_UNIT_TEST(ShouldReturnEmptyMedianKeyWhenWindowExpires) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(1));
    const TInstant t0 = TInstant::Now();
    m.Add(7, 16, t0);

    // when
    const auto median = m.GetMedianKey(t0 + TDuration::Seconds(2));

    // then
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(median), 0u);
}

Y_UNIT_TEST(ShouldReturnMedianKeyWhenBothCutsAreEquallyBalanced) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 16, t0);
    m.Add(20, 16, t0);
    m.Add(30, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 20u);
}

Y_UNIT_TEST(ShouldReturnNoSplitKeyWhenOneKeyIsSampled) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(42, 16, t0);
    m.Add(42, 32, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(!splitKey);
}

Y_UNIT_TEST(ShouldReturnLastKeyWhenItIsMedian) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 16, t0);
    m.Add(20, 64, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 20u);
}

Y_UNIT_TEST(ShouldReturnNextKeyWhenFirstKeyCarriesMostWeight) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 576, t0);
    m.Add(20, 384, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 20u);
}

Y_UNIT_TEST(ShouldReturnNoSplitKeyWhenFirstKeyCarriesOverNinetyPercent) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 960, t0);
    m.Add(20, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(!splitKey);
}

Y_UNIT_TEST(ShouldReturnSplitKeyWhenLighterSideCarriesExactlyTenPercent) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 144, t0);
    m.Add(20, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 20u);
}

Y_UNIT_TEST(ShouldReturnNoSplitKeyWhenLighterSideCarriesLessThanTenPercent) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 160, t0);
    m.Add(20, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(!splitKey);
}

Y_UNIT_TEST(ShouldReturnHotMiddleKeyWhenEachSideKeepsTenPercent) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 32, t0);
    m.Add(20, 192, t0);
    m.Add(30, 32, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 20u);
}

Y_UNIT_TEST(ShouldReturnNoSplitKeyWhenHotMiddleKeyLeavesLessThanTenPercentOnLighterSide) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(10, 16, t0);
    m.Add(20, 192, t0);
    m.Add(30, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(!splitKey);
}

Y_UNIT_TEST(ShouldSumWeightsOfRepeatedKeyWhenChoosingBalancedSplitKey) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(4));
    const TInstant t0 = TInstant::Now();
    m.Add(42, 32, t0);
    m.Add(42, 32, t0);
    m.Add(90, 16, t0);
    m.Add(100, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(1));

    // then
    UNIT_ASSERT(splitKey);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*splitKey), 90u);
}

Y_UNIT_TEST(ShouldReturnNoBalancedSplitKeyWhenWindowExpires) {
    // given
    TPartitioningKeysManager m(1, TDuration::Seconds(1));
    const TInstant t0 = TInstant::Now();
    m.Add(7, 16, t0);
    m.Add(9, 16, t0);

    // when
    const auto splitKey = m.FindBalancedSplitKey(t0 + TDuration::Seconds(2));

    // then
    UNIT_ASSERT(!splitKey);
}

} // Y_UNIT_TEST_SUITE(TPartitioningKeysManagerCommonTest)

} // namespace NKikimr::NPQ
