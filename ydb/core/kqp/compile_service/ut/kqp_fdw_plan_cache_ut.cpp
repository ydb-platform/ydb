#include <ydb/core/kqp/compile_service/kqp_fdw_plan_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

TFdwPlanPtr MakePlan(const TString& text, TVector<TFdwTableSize> sizes = {}) {
    const TFdwGenericPlanKey key("context", false, 0, text);
    return std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{key, {}, std::move(sizes), {}, {}});
}

} // namespace

Y_UNIT_TEST_SUITE(KqpFdwPlanCache) {
    Y_UNIT_TEST(ClearDropsPlans) {
        // Pending builds hand intrusive pointers to the cache: it lives on the heap.
        const auto cache = MakeIntrusive<TFdwPlanCache>(size_t(10), TDuration::Hours(1));
        const auto plan = MakePlan("SELECT 1");
        cache->Insert(plan);
        TFdwPlanBuild found;
        const auto hit = cache->FindOrStartBuild(plan->Key, {}, found);
        UNIT_ASSERT(hit.HasValue() && hit.GetValue() == plan);
        cache->Clear();
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 0);
        // No plan outlives an invalidation: the next lookup starts a build instead.
        TFdwPlanBuild started;
        const auto miss = cache->FindOrStartBuild(plan->Key, {}, started);
        UNIT_ASSERT(!miss.Initialized());
    }

    Y_UNIT_TEST(EvictsLeastRecentlyUsed) {
        const auto cache = MakeIntrusive<TFdwPlanCache>(size_t(2), TDuration::Hours(1));
        const auto first = MakePlan("SELECT 1"), second = MakePlan("SELECT 2"), third = MakePlan("SELECT 3");
        UNIT_ASSERT_VALUES_EQUAL(cache->Insert(first), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->Insert(second), 0);
        // A lookup promotes the first plan, so the third one evicts the second.
        TFdwPlanBuild build;
        UNIT_ASSERT(cache->FindOrStartBuild(first->Key, {}, build).HasValue());
        UNIT_ASSERT_VALUES_EQUAL(cache->Insert(third), 1);
        UNIT_ASSERT(cache->FindOrStartBuild(first->Key, {}, build).HasValue());
        UNIT_ASSERT(cache->FindOrStartBuild(third->Key, {}, build).HasValue());
        UNIT_ASSERT(!cache->FindOrStartBuild(second->Key, {}, build).Initialized());
        build.Finish({});
        // A plan with the same key replaces the stored one.
        const auto replacement = MakePlan("SELECT 3");
        UNIT_ASSERT_VALUES_EQUAL(cache->Insert(replacement), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 2);
        UNIT_ASSERT(cache->FindOrStartBuild(third->Key, {}, build).GetValue() == replacement);
    }

    Y_UNIT_TEST(WaitersShareCompatibleBuild) {
        const auto cache = MakeIntrusive<TFdwPlanCache>(size_t(10), TDuration::Hours(1));
        const TFdwGenericPlanKey key("context", false, 0, "SELECT 1");
        const TVector<TFdwTableSize> small{{4, 100}}, large{{64, 1600}};
        TFdwPlanBuild owner;
        UNIT_ASSERT(!cache->FindOrStartBuild(key, small, owner).Initialized());
        // A compatible request waits for the build, an incompatible one starts its own.
        TFdwPlanBuild waiter, other;
        const auto waiting = cache->FindOrStartBuild(key, {{6, 150}}, waiter);
        UNIT_ASSERT(waiting.Initialized() && !waiting.HasValue());
        UNIT_ASSERT(!cache->FindOrStartBuild(key, large, other).Initialized());
        const auto plan = MakePlan("SELECT 1", small);
        owner.Finish(plan);
        UNIT_ASSERT(waiting.HasValue() && waiting.GetValue() == plan);
        // A build that ends without a plan releases its waiters with nothing.
        TFdwPlanBuild late;
        const auto empty = cache->FindOrStartBuild(key, large, late);
        UNIT_ASSERT(empty.Initialized());
        other.Finish({});
        UNIT_ASSERT(empty.HasValue() && !empty.GetValue());
    }

    Y_UNIT_TEST(EraseIfCurrentKeepsReplacement) {
        const auto cache = MakeIntrusive<TFdwPlanCache>(size_t(10), TDuration::Hours(1));
        const auto tried = MakePlan("SELECT 1"), replacement = MakePlan("SELECT 1");
        cache->Insert(tried);
        cache->Insert(replacement);
        cache->EraseIfCurrent(*tried);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 1);
        cache->EraseIfCurrent(*replacement);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 0);
    }
}

} // namespace NKikimr::NKqp
