#include <ydb/core/kqp/compile_service/kqp_compile_service.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

TFdwPlanPtr MakePlan(const TString& text, ui64 generation) {
    const TFdwGenericPlanKey key("context", false, generation, text + "/signature");
    return std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{key, {}, {}, {}, {}});
}

} // namespace

Y_UNIT_TEST_SUITE(KqpQueryCacheGenericPlans) {
    Y_UNIT_TEST(ClearDropsGenericPlans) {
        // The cache hands intrusive pointers to itself to pending builds: it lives on the heap.
        const auto cache = MakeIntrusive<TKqpQueryCache>(size_t(10), TDuration::Hours(1));
        const auto plan = MakePlan("SELECT 1", 0);
        cache->Insert(plan);
        TFdwPlanBuild found;
        const auto hit = cache->FindOrStartFdwBuild(plan->Key, {}, found);
        UNIT_ASSERT(hit.HasValue() && hit.GetValue() == plan);
        cache->Clear();
        // No plan outlives an invalidation: the next lookup starts a build instead.
        TFdwPlanBuild started;
        const auto miss = cache->FindOrStartFdwBuild(plan->Key, {}, started);
        UNIT_ASSERT(!miss.HasValue());
        started.Finish({});
    }
}

} // namespace NKikimr::NKqp
