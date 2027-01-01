#include <ydb/core/persqueue/pqtablet/common/memory_usage.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

Y_UNIT_TEST_SUITE(TTabletMemoryUsageTests) {

Y_UNIT_TEST(AddSubAndUpdate) {
    TTabletMemoryUsage usage;
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 0);

    usage.Add(100);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 100);

    usage.Sub(40);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 60);

    usage.Sub(100);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 0);

    ui64 accounted = 0;
    usage.Update(accounted, 25);
    UNIT_ASSERT_VALUES_EQUAL(accounted, 25);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 25);

    usage.Update(accounted, 10);
    UNIT_ASSERT_VALUES_EQUAL(accounted, 10);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 10);

    usage.Update(accounted, 0);
    UNIT_ASSERT_VALUES_EQUAL(accounted, 0);
    UNIT_ASSERT_VALUES_EQUAL(usage.Get(), 0);
}

} // TTabletMemoryUsageTests

} // namespace NKikimr::NPQ
