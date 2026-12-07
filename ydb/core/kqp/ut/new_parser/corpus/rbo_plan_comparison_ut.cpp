#include "rbo_plan_comparison.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

TCapturedPlan Plan(ui32 resultIndex = 0) {
    NKikimrKqpRbo::TPlanRoot proto;
    proto.SetInput(0);
    proto.AddOperators()->MutableEmptySource()->SetInput(0);
    // The comparator treats the serializer's expression graph as opaque bytes.
    proto.SetExpressions("1.000000001");
    proto.AddQueryColumns("a");
    proto.AddQueryColumns("b");
    proto.SetResultIndex(resultIndex);
    proto.SetPhysicalTxGroup(0);
    proto.SetEffectPriority(0);
    proto.SetUnorderedResult(false);
    return {std::move(proto), {}};
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPreCboPlanComparison) {
    Y_UNIT_TEST(ExactExpressionBytesAndColumnOrder) {
        const TVector<TCapturedPlan> first{Plan()};
        auto second = first;
        auto equal = ComparePreCboPlans(first, second);
        UNIT_ASSERT(equal.Mismatch.empty());
        UNIT_ASSERT_VALUES_EQUAL(equal.ComparedRoots, 1);
        UNIT_ASSERT(equal.Gaps.GetArraySafe().empty());

        second[0].Snapshot->SetExpressions("1.000000002");
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[0].Snapshot->MutableExpressions()->append(1, '\0');
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[0].Snapshot->MutableQueryColumns()->SwapElements(0, 1);
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
    }

    Y_UNIT_TEST(ChecksEveryRootAndIdentityField) {
        const TVector<TCapturedPlan> first{Plan(), Plan(1)};
        auto second = first;
        second[1].Snapshot->SetExpressions("changed");
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[1].Snapshot->SetResultIndex(0);
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[0].Snapshot->ClearResultIndex(); // Absent differs from result slot 0.
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[1].Snapshot->SetPhysicalTxGroup(1);
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[1].Snapshot->SetEffectPriority(1);
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second[1].Snapshot->SetUnorderedResult(true);
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        second = first;
        second.pop_back();
        UNIT_ASSERT(!ComparePreCboPlans(first, second).Mismatch.empty());
        UNIT_ASSERT(!ComparePreCboPlans(first, {}).Mismatch.empty());
    }

    Y_UNIT_TEST(MissingAndFailedCapturesAreCoverageGaps) {
        for (const auto& plans : TVector<TVector<TCapturedPlan>>{
                {}, {TCapturedPlan{}}, {{NKikimrKqpRbo::TPlanRoot{}, {}}},
                {{std::nullopt, "serialization failed"}}}) {
            auto comparison = ComparePreCboPlans(plans, plans);
            UNIT_ASSERT(comparison.Mismatch.empty());
            UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 0);
            UNIT_ASSERT(!comparison.Gaps.GetArraySafe().empty());
        }
        const TVector<TCapturedPlan> partial{{std::nullopt, "serialization failed"}, Plan(1)};
        auto comparison = ComparePreCboPlans(partial, partial);
        UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
        UNIT_ASSERT_VALUES_EQUAL(comparison.Gaps.GetArraySafe().size(), 1);
        auto changed = partial;
        changed[1].Snapshot->SetExpressions("changed");
        UNIT_ASSERT(!ComparePreCboPlans(partial, changed).Mismatch.empty());
        auto missing = ComparePreCboPlans({Plan()}, {TCapturedPlan{}});
        UNIT_ASSERT_VALUES_EQUAL(missing.ComparedRoots, 0);
        UNIT_ASSERT_VALUES_EQUAL(missing.Gaps.GetArraySafe().size(), 1);
    }

    Y_UNIT_TEST(CaptureOwnsProtobufAndRecordsFailures) {
        TPreCboPlanCapture capture;
        auto proto = *Plan().Snapshot;
        const TString original = proto.SerializeAsString();
        capture.OnPlanSerialized(proto);
        proto.Clear();
        capture.OnPlanSerializationFailed("unsupported operator");
        const auto plans = capture.GetPlans();
        UNIT_ASSERT_VALUES_EQUAL(plans.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(plans[0].Snapshot->SerializeAsString(), original);
        UNIT_ASSERT(!plans[1].Snapshot);
        UNIT_ASSERT_VALUES_EQUAL(plans[1].Error, "unsupported operator");
    }
}

} // namespace NKikimr::NKqp
