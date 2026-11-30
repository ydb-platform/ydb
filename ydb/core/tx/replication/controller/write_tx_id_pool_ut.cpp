#include "write_tx_id_pool.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(WriteTxIdPool) {
    Y_UNIT_TEST(ShouldNeedRefillWhenFewerThanMinimumAreFree) {
        // given
        TWriteTxIdPool pool(TWriteTxIdPoolConfig{.MinFreeWriteTxIds = 3});

        // when
        pool.Add({1, 2});

        // then
        UNIT_ASSERT(pool.NeedsRefill());
    }

    Y_UNIT_TEST(ShouldNotNeedRefillWhenMinimumIsFree) {
        // given
        TWriteTxIdPool pool(TWriteTxIdPoolConfig{.MinFreeWriteTxIds = 3});

        // when
        pool.Add({1, 2, 3});

        // then
        UNIT_ASSERT(!pool.NeedsRefill());
    }

    Y_UNIT_TEST(ShouldExtractFirstAddedWriteTxIdWhenPoolHasSeveral) {
        // given
        TWriteTxIdPool pool(TWriteTxIdPoolConfig{.MinFreeWriteTxIds = 1});
        pool.Add({1, 2});

        // when
        const auto first = pool.Extract();

        // then
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(*first, 1);
        UNIT_ASSERT_VALUES_EQUAL(pool.Count(), 1);
    }

    Y_UNIT_TEST(ShouldExtractNothingWhenPoolIsEmpty) {
        // given
        TWriteTxIdPool pool(TWriteTxIdPoolConfig{.MinFreeWriteTxIds = 1});

        // when
        const auto writeTxId = pool.Extract();

        // then
        UNIT_ASSERT(!writeTxId);
    }
}

}
