#include <ydb/core/kqp/compile_service/peephole_cache.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

using namespace NKikimr::NKqp;

namespace {

struct TFragment : TPeepholeResult {
    explicit TFragment(size_t bytes) : Bytes(bytes) {}
    ui64 ByteSize() const override { return Bytes; }
    size_t Bytes;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpPeepholeCache) {
    Y_UNIT_TEST(AdmissionPromotionAndLifetime) {
        const auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        const auto& metrics = counters->PeepholeCache;
        const size_t emptyEntryBytes = TPeepholeCacheEntry::EstimatedOverhead + 1; // one-byte key
        const size_t budget = 2 * emptyEntryBytes + 5;
        TKqpPeepholeCache cache(budget, metrics);
        const auto first = std::make_shared<TFragment>(0);
        cache.Publish({{"a", first}});
        cache.Publish({{"second", std::make_shared<TFragment>(0)}});
        UNIT_ASSERT_VALUES_EQUAL(metrics.Bytes->Val(), budget);
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        cache.Publish({{"c", std::make_shared<TFragment>(5)}});
        UNIT_ASSERT(!cache.Find("second"));
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        cache.Publish({{"a", std::make_shared<TFragment>(std::numeric_limits<size_t>::max())}, {"d", nullptr}});
        cache.Publish({{TString(budget, 'k'), first}});
        UNIT_ASSERT_EQUAL(cache.Find("a"), first);
        UNIT_ASSERT(!cache.Find("d"));
        auto held = cache.Find("c");
        UNIT_ASSERT(held);
        cache.Publish({{"c", std::make_shared<TFragment>(2)}});
        UNIT_ASSERT_VALUES_EQUAL(metrics.Bytes->Val(), 2 * emptyEntryBytes + 2);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Entries->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Evictions->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(metrics.RejectedTooLarge->Val(), 2);
        cache.Clear();
        UNIT_ASSERT(!cache.Find("c"));
        UNIT_ASSERT_VALUES_EQUAL(held->ByteSize(), 5);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Hits->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Misses->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Bytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Entries->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metrics.Evictions->Val(), 1);
    }
}
