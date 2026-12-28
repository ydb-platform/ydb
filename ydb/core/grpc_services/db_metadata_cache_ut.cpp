#include "db_metadata_cache.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(DatabaseMetadataCache) {
    Y_UNIT_TEST(BoardRetryBacksOffAndResetsAfterRecovery) {
        TDatabaseMetadataCache::TBoardRetry retry;
        for (ui32 delayMs : {2000, 4000, 5000, 5000}) {
            const auto timer = retry.OnFailure();
            UNIT_ASSERT(timer);
            UNIT_ASSERT_VALUES_EQUAL(timer->second, TDuration::MilliSeconds(delayMs));
            UNIT_ASSERT(!retry.OnFailure());
            UNIT_ASSERT(retry.OnTimer(timer->first));
            UNIT_ASSERT(!retry.OnTimer(timer->first));
        }
        retry.Reset();
        const auto first = retry.OnFailure();
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->second, TBoardRetrySettings{}.StartDelayMs);
    }

    Y_UNIT_TEST(BoardRetryIgnoresTimerFromBeforeDisable) {
        TDatabaseMetadataCache::TBoardRetry retry;
        const auto stale = retry.OnFailure();
        retry.Reset();
        UNIT_ASSERT(!retry.OnTimer(stale->first));
        const auto current = retry.OnFailure();
        UNIT_ASSERT(!retry.OnTimer(stale->first));
        UNIT_ASSERT(retry.OnTimer(current->first));
    }
}

} // namespace NKikimr
