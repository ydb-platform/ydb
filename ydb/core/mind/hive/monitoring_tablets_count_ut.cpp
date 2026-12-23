#include <ydb/core/mind/hive/monitoring_tablets_count.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

using namespace NKikimr::NHive;

Y_UNIT_TEST_SUITE(MonitoringTabletsCount) {
    Y_UNIT_TEST(ThresholdWithoutConfirmation) {
        for (ui64 count : {0, 999, 1000}) {
            UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(count, 0));
        }
        // The selection can grow after a preview that did not ask for confirmation.
        for (ui64 count = 1001; count <= 1011; ++count) {
            UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(count, 0));
        }
    }

    Y_UNIT_TEST(ExplicitConfirmationTolerance) {
        for (ui64 count = 1001; count <= 1010; ++count) {
            UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(count, 1000));
        }
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(1011, 1000));

        UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(2000, 1990));
        UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(2000, 2010));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(2000, 1989));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(2000, 2011));
    }

    Y_UNIT_TEST(LargeCounts) {
        constexpr i64 maxSigned = std::numeric_limits<i64>::max();
        constexpr ui64 maxUnsigned = std::numeric_limits<ui64>::max();
        UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(maxSigned, maxSigned));
        UNIT_ASSERT(IsMonitoringTabletsCountConfirmed(ui64(maxSigned) + 10, maxSigned));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(ui64(maxSigned) + 11, maxSigned));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(maxUnsigned, maxSigned));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(maxUnsigned, 0));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(maxUnsigned, 1));
        UNIT_ASSERT(!IsMonitoringTabletsCountConfirmed(1001, std::numeric_limits<i64>::min()));
    }
}
