#include "rbo_plan_comparison.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>

namespace NKikimr::NKqp {
namespace {

NJson::TJsonValue Parse(const TString& json) {
    NJson::TJsonValue result;
    NJson::ReadJsonTree(json, &result, true);
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(KqpTranslatedPlanComparison) {
    Y_UNIT_TEST(StructuralComparisonPreservesValuesAndArrayOrder) {
        auto first = Parse(R"([[{"identity":{"result_index":0},"snapshot":{"nodes":["scan","filter"],"literal":1}}]])");
        auto reorderedKeys = Parse(R"([[{"snapshot":{"literal":1,"nodes":["scan","filter"]},"identity":{"result_index":0}}]])");
        auto equal = CompareTranslatedPlans(first, reorderedKeys);
        UNIT_ASSERT(equal.Mismatch.empty());
        UNIT_ASSERT_VALUES_EQUAL(equal.ComparedRoots, 1);
        UNIT_ASSERT(equal.Gaps.GetArraySafe().empty());
        reorderedKeys[0][0]["snapshot"]["literal"] = 2;
        UNIT_ASSERT(!CompareTranslatedPlans(first, reorderedKeys).Mismatch.empty());
        reorderedKeys = first;
        reorderedKeys[0][0]["snapshot"]["nodes"] = Parse(R"(["filter","scan"])");
        UNIT_ASSERT(!CompareTranslatedPlans(first, reorderedKeys).Mismatch.empty());
    }

    Y_UNIT_TEST(UnorderedCollectionsAndExactFloatingPointLiterals) {
        auto left = Parse(R"([[{"identity":{},"snapshot":{"plan":{"nodes":[
            {"id":"scan","op":"scan","columns":[{"output":"a","source":"x"},{"output":"b","source":"y"}]},
            {"id":"sort","op":"sort","input":"scan","order":["a","b"]}],"root":"sort"}}}]])");
        auto right = left;
        auto& nodes = right[0][0]["snapshot"]["plan"]["nodes"].GetArraySafe();
        std::reverse(nodes[0]["columns"].GetArraySafe().begin(), nodes[0]["columns"].GetArraySafe().end());
        std::reverse(nodes.begin(), nodes.end());
        UNIT_ASSERT(CompareTranslatedPlans(left, right).Mismatch.empty());
        nodes[0]["order"] = Parse(R"(["b","a"])");
        UNIT_ASSERT(!CompareTranslatedPlans(left, right).Mismatch.empty());

        left = Parse(R"([[{"identity":{},"snapshot":{"literal":1.000000001}}]])");
        right = Parse(R"([[{"identity":{},"snapshot":{"literal":1.000000002}}]])");
        UNIT_ASSERT(!CompareTranslatedPlans(left, right).Mismatch.empty());
    }

    Y_UNIT_TEST(ChecksEveryRootAndResultSlot) {
        auto first = Parse(R"([[{"identity":{"result_index":0},"snapshot":{"value":1}},
                               {"identity":{"result_index":1},"snapshot":{"value":2}}]])");
        auto second = first;
        second[0][1]["snapshot"]["value"] = 3;
        UNIT_ASSERT(!CompareTranslatedPlans(first, second).Mismatch.empty());
        second = first;
        second[0][1]["identity"]["result_index"] = 0;
        UNIT_ASSERT(!CompareTranslatedPlans(first, second).Mismatch.empty());
        second = Parse(R"([[{"identity":{"result_index":0},"snapshot":{"value":1}}]])");
        UNIT_ASSERT(!CompareTranslatedPlans(first, second).Mismatch.empty());
        UNIT_ASSERT(!CompareTranslatedPlans(first, Parse("[]")).Mismatch.empty());
    }

    Y_UNIT_TEST(MissingAndUnsupportedAreCoverageGaps) {
        for (const TString json : {"[]", "[[]]", R"([[{"identity":{},"unsupported":"write"}]])", R"([[{"identity":{},"snapshot":null}]])", R"([[{"identity":{},"snapshot":{}}]])"}) {
            auto comparison = CompareTranslatedPlans(Parse(json), Parse(json));
            UNIT_ASSERT(comparison.Mismatch.empty());
            UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 0);
            UNIT_ASSERT(!comparison.Gaps.GetArraySafe().empty());
        }
        auto partial = Parse(R"([[{"identity":{"result_index":0},"snapshot":{"value":1}},
                                 {"identity":{},"unsupported":"write"}]])");
        auto comparison = CompareTranslatedPlans(partial, partial);
        UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
        UNIT_ASSERT_VALUES_EQUAL(comparison.Gaps.GetArraySafe().size(), 1);
    }
}

} // namespace NKikimr::NKqp
