#include <ydb/core/kqp/common/compile_cache/peephole_cache.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NKqp;

namespace {

struct TFragment : TPeepholeResult {
    explicit TFragment(size_t bytes) : Bytes(bytes) {}
    ui64 ByteSize() const override { return Bytes; }
    size_t Bytes;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpPeepholeCache) {
    Y_UNIT_TEST(ZeroBudgetIsUnlimited) {
        TKqpPeepholeCache cache(0, MakeIntrusive<::NMonitoring::TDynamicCounters>());
        cache.Publish({{"a", std::make_shared<TFragment>(10)}, {"b", std::make_shared<TFragment>(11)}});
        UNIT_ASSERT(cache.Find("a"));
        UNIT_ASSERT(cache.Find("b"));
    }

    Y_UNIT_TEST(AdmissionPromotionAndLifetime) {
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TKqpPeepholeCache cache(10, counters);
        const auto first = std::make_shared<TFragment>(3);
        cache.Publish({{"a", first}});
        cache.Publish({{"b", std::make_shared<TFragment>(4)}});
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        cache.Publish({{"c", std::make_shared<TFragment>(5)}});
        UNIT_ASSERT(!cache.Find("b"));
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        cache.Publish({{"a", std::make_shared<TFragment>(11)}, {"d", nullptr}});
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        UNIT_ASSERT(!cache.Find("d"));
        auto held = cache.Find("c");
        UNIT_ASSERT(held);
        cache.Publish({{"c", std::make_shared<TFragment>(2)}});
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Bytes")->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Entries")->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Evictions", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("RejectedTooLarge", true)->Val(), 1);
        cache.Clear();
        UNIT_ASSERT(!cache.Find("c"));
        UNIT_ASSERT_VALUES_EQUAL(held->ByteSize(), 5);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Hits", true)->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Misses", true)->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Bytes")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Entries")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Evictions", true)->Val(), 1);
    }
}
