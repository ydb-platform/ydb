#include <ydb/core/base/pool_cpu_limit.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TPoolCpuLimit) {
    Y_UNIT_TEST(FractionalSharedThreads) {
        const struct { double Threads; ui32 Legacy; ui64 MicroCores; } cases[] = {
            {1.99, 1, 1'990'000}, {2.00, 2, 2'000'000},
            {2.01, 2, 2'010'000}, {3.97, 3, 3'970'000},
        };
        for (auto c : cases) {
            NKikimrWhiteboard::TSystemStateInfo::TPoolStats stats;
            SetPoolCpuLimit(stats, c.Threads);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetLimit(), c.Legacy);
            UNIT_ASSERT_VALUES_EQUAL(GetPoolCpuLimitMicroCores(stats), c.MicroCores);
        }
    }

    Y_UNIT_TEST(LegacySender) {
        NKikimrWhiteboard::TSystemStateInfo::TPoolStats stats;
        stats.SetLimit(5000);
        UNIT_ASSERT_VALUES_EQUAL(GetPoolCpuLimitMicroCores(stats), 5'000'000'000ULL);
        stats.SetLimitMicroCores(0);
        UNIT_ASSERT_VALUES_EQUAL(GetPoolCpuLimitMicroCores(stats), 0);
    }
}

} // namespace NKikimr
