#include <ydb/core/kqp/compile_service/kqp_compile_service.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

TFdwPlanPtr MakePlan(const TString& text, ui64 generation) {
    const TFdwGenericPlanKey key("context", false, generation, text + "/signature");
    const TFdwGenericPlanKey textKey("context", false, generation, MakeFdwTextKey(false, text));
    return std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{key, textKey, {}, {}, {}, {}, {}, {}});
}

} // namespace

Y_UNIT_TEST_SUITE(KqpQueryCacheGenericPlans) {
    Y_UNIT_TEST(ClearDropsGenericPlans) {
        TKqpQueryCache cache(10, TDuration::Hours(1));
        const auto plan = MakePlan("SELECT 1", 0);
        cache.Insert(plan);
        UNIT_ASSERT_VALUES_EQUAL(cache.FindFdwPlansByText(plan->TextKey).size(), 1);
        cache.Clear();
        // The text index goes with the entries: no plan outlives an invalidation.
        UNIT_ASSERT(cache.FindFdwPlansByText(plan->TextKey).empty());
        const auto next = MakePlan("SELECT 1", 1);
        cache.Insert(next);
        UNIT_ASSERT_VALUES_EQUAL(cache.FindFdwPlansByText(next->TextKey).size(), 1);
    }

    Y_UNIT_TEST(InsertBoundRefusesStaleGeneration) {
        TKqpQueryCache cache(10, TDuration::Hours(1));
        const auto plan = MakePlan("SELECT 1", 0);
        cache.Insert(plan);
        const auto result = TKqpCompileResult::Make("uid", Ydb::StatusIds::SUCCESS, {}, ETableReadType::Other);
        // The configuration changed while the session was loading metadata: the bound result is refused.
        cache.SetConfigGeneration(1);
        UNIT_ASSERT(!cache.InsertBound(result, *plan, 0));
    }
}

} // namespace NKikimr::NKqp
