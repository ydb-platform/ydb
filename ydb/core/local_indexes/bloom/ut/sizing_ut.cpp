#include <ydb/core/local_indexes/bloom/sizing.h>

#include <library/cpp/testing/unittest/registar.h>

#include <cmath>

namespace NKikimr::NLocalIndex::NBloom {

Y_UNIT_TEST_SUITE(BloomSizing) {
    Y_UNIT_TEST(EstimatesDistinctCountFromHalfFullFilter) {
        const auto count = EstimateDistinctCount(32, 64, 1);
        UNIT_ASSERT(count);
        UNIT_ASSERT_DOUBLES_EQUAL(*count, 64 * std::log(2.0), 1e-10);
    }

    Y_UNIT_TEST(DoesNotEstimateDistinctCountFromFullFilter) {
        UNIT_ASSERT(!EstimateDistinctCount(64, 64, 3));
    }

    Y_UNIT_TEST(CalculatesSizeForConfiguredProbability) {
        UNIT_ASSERT_VALUES_EQUAL(CalculateBitCountForFalsePositiveProbability(28, 3, 0.1), 135);
    }

    Y_UNIT_TEST(UsesMinimumOfTenDistinctValues) {
        UNIT_ASSERT_VALUES_EQUAL(
            CalculateBitCountForFalsePositiveProbability(1, 3, 0.1), CalculateBitCountForFalsePositiveProbability(10, 3, 0.1));
    }
}

}   // namespace NKikimr::NLocalIndex::NBloom
