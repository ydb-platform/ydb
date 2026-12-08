#include "rbo_plan_comparison.h"

#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <util/string/cast.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

TCapturedPlan Plan(ui32 resultIndex = 0) {
    NKikimrKqpRbo::TPlanRoot proto;
    proto.SetInput(0);
    proto.AddOperators()->MutableEmptySource()->SetInput(0);
    // Exercise the byte-identical fast path, plus rejection of malformed graphs.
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
    }

    Y_UNIT_TEST(UnequalCaptureCountsAreCoverageGaps) {
        for (const TVector<TCapturedPlan>& legacy : {TVector<TCapturedPlan>{}, {Plan()}, {Plan(), Plan(1)}}) {
            for (const TVector<TCapturedPlan>& candidate : {TVector<TCapturedPlan>{}, {Plan()}, {Plan(), Plan(1)}}) {
                if (legacy.size() == candidate.size()) {
                    continue;
                }
                const auto comparison = ComparePreCboPlans(legacy, candidate);
                UNIT_ASSERT_C(comparison.Mismatch.empty(), comparison.Mismatch);
                UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 0);
                UNIT_ASSERT_VALUES_EQUAL(comparison.Gaps.GetArraySafe().size(), 1);
                const auto& gap = comparison.Gaps.GetArraySafe().front();
                UNIT_ASSERT_VALUES_EQUAL(gap["legacy_captures"].GetUIntegerSafe(), legacy.size());
                UNIT_ASSERT_VALUES_EQUAL(gap["candidate_captures"].GetUIntegerSafe(), candidate.size());
            }
        }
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

namespace {
TCapturedPlan StructuralPlan(bool renumber = false, ui32 line = 1,
    TString literal = "1", TString parameter = "$p", TString type = "Int64", bool swapUses = false,
    ui32 atomFlags = NYql::TNodeFlags::ArbitraryContent, bool shareVolatile = true) {
    NYql::TExprContext ctx;
    const auto pos = ctx.AppendPosition(NYql::TPosition(1, line, "query.sql"));
    const ui32 k = renumber ? 3 : 0, v = renumber ? 2 : 1;
    const auto atom = [&](TStringBuf value) { return ctx.NewAtom(pos, value, atomFlags); };
    const auto dataType = ctx.NewCallable(pos, "DataType", {atom(type)});
    const auto table = ctx.NewCallable(pos, "KqpTable", {atom("/Root/t")});
    const auto row = ctx.NewArgument(pos, renumber ? "native_row" : "legacy_row");
    const auto member = [&](ui32 id) { return ctx.NewCallable(pos, "Member", {row, atom(ToString(id))}); };
    const auto value = ctx.NewCallable(pos, "Int64", {atom(literal)});
    const auto param = ctx.NewCallable(pos, "Parameter", {atom(parameter), dataType});
    const auto random = ctx.NewCallable(pos, "Random", {value});
    const auto secondRandom = shareVolatile ? random : ctx.NewCallable(pos, "Random", {value});
    const auto body = ctx.NewCallable(pos, "AsTuple", {member(swapUses ? v : k), member(swapUses ? k : v), value, param, random, secondRandom});
    const auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), NYql::TExprNode::TPtr(body));
    const auto rowType = ctx.NewCallable(pos, "StructType", {
        ctx.NewList(pos, {atom(ToString(k)), dataType}), ctx.NewList(pos, {atom(ToString(v)), dataType})});
    const auto expressions = ctx.NewList(pos, {table, lambda, rowType});
    NKikimrKqpRbo::TPlanRoot plan;
    for (ui32 i = 0; i <= std::max(k, v); ++i) {
        auto& iu = *plan.AddInfoUnits();
        iu.SetAlias(renumber ? "native" : "legacy");
        iu.SetColumn(i == k ? "k" : i == v ? "v" : "unused");
    }
    auto* read = plan.AddOperators()->MutableRead();
    read->SetTableCallable(0);
    // Serialized sets are sorted by ID, which is not an allocation-independent order.
    read->AddColumns(std::min(k, v)); read->AddColumns(std::max(k, v));
    auto* filter = plan.AddOperators();
    filter->AddInputs(0); filter->MutableFilter()->SetExpression(1);
    plan.SetInput(1);
    for (const auto& [id, name] : TVector<std::pair<ui32, TString>>{{k, "k"}, {v, "v"}}) {
        auto* column = plan.AddColumns(); column->SetId(id); column->SetName(name);
        plan.AddQueryColumns(name);
    }
    plan.AddExpressionEntries();
    auto* annotation = plan.AddExpressionEntries(); annotation->SetTyped(true); annotation->AddArgTypes(2);
    plan.AddExpressionEntries()->SetIsType(true);
    plan.SetExpressions(NYql::SerializeGraph(*expressions, ctx, NYql::TSerializedExprGraphComponents::Positions));
    plan.MutablePos()->SetRow(line);
    if (renumber) {
        plan.MutableOperators()->SwapElements(0, 1);
        plan.SetInput(0);
        plan.MutableOperators(0)->SetInputs(0, 1);
        plan.MutableOperators(0)->MutableFilter()->SetExpression(2);
        plan.MutableOperators(1)->MutableRead()->SetTableCallable(1);
        plan.MutableExpressionEntries()->SwapElements(0, 2);
        plan.MutableExpressionEntries()->SwapElements(1, 2);
        plan.MutableExpressionEntries(2)->SetArgTypes(0, 0);
        plan.SetExpressions(NYql::SerializeGraph(*ctx.NewList(pos, {rowType, table, lambda}), ctx,
            NYql::TSerializedExprGraphComponents::Positions));
    }
    return {std::move(plan), {}};
}
}

Y_UNIT_TEST_SUITE(KqpPreCboStructuralComparison) {
    Y_UNIT_TEST(PositionsIdsArgumentNamesAndDeadRegistryEntries) {
        const auto comparison = ComparePreCboPlans({StructuralPlan()}, {StructuralPlan(true, 15)});
        UNIT_ASSERT_C(comparison.Mismatch.empty(), comparison.Mismatch);
        UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
        UNIT_ASSERT(comparison.Gaps.GetArraySafe().empty());
    }

    Y_UNIT_TEST(MapDefinitionOrderFollowsMappedOutputs) {
        auto first = StructuralPlan();
        auto second = StructuralPlan(true);
        for (auto* capture : {&first, &second}) {
            auto& plan = *capture->Snapshot;
            const bool renumber = capture == &second;
            while (plan.InfoUnitsSize() < 8) { plan.AddInfoUnits()->SetColumn("temporary"); }
            const ui32 a = renumber ? 7 : 4, b = renumber ? 6 : 5;
            auto* op = plan.AddOperators();
            op->AddInputs(plan.GetInput());
            for (ui32 output : {std::min(a, b), std::max(a, b)}) {
                auto* element = op->MutableMap()->AddElements();
                element->SetOutput(output);
                element->SetExpression(renumber ? 2 : 1);
            }
            plan.SetInput(2);
            plan.MutableColumns(0)->SetId(a);
            plan.MutableColumns(1)->SetId(b);
        }
        const auto comparison = ComparePreCboPlans({first}, {second});
        UNIT_ASSERT_C(comparison.Mismatch.empty(), comparison.Mismatch);
        UNIT_ASSERT_VALUES_EQUAL(comparison.ComparedRoots, 1);
    }

    Y_UNIT_TEST(QuotingStyleIsFormattingButBinaryContentAndSharingMatter) {
        const TVector<TCapturedPlan> first{StructuralPlan()};
        const auto plain = StructuralPlan(true, 15, "1", "$p", "Int64", false, NYql::TNodeFlags::Default);
        const auto equal = ComparePreCboPlans(first, {plain});
        UNIT_ASSERT_C(equal.Mismatch.empty(), equal.Mismatch);
        const auto binary = StructuralPlan(true, 15, "1", "$p", "Int64", false, NYql::TNodeFlags::BinaryContent);
        UNIT_ASSERT(!ComparePreCboPlans(first, {binary}).Mismatch.empty());
        const auto unshared = StructuralPlan(true, 15, "1", "$p", "Int64", false, NYql::TNodeFlags::Default, false);
        UNIT_ASSERT(!ComparePreCboPlans(first, {unshared}).Mismatch.empty());
    }

    Y_UNIT_TEST(DeadRowTypeFieldsAreIgnoredButLiveTypesAreChecked) {
        const TVector<TCapturedPlan> first{StructuralPlan()};
        auto second = StructuralPlan(true);
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;
        auto graph = NYql::DeserializeGraph(pos, second.Snapshot->GetExpressions(), ctx);
        auto fields = graph->Child(0)->ChildrenList();
        fields.push_back(ctx.NewList(pos, {ctx.NewAtom(pos, "4"), ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Utf8")})}));
        second.Snapshot->AddInfoUnits()->SetColumn("dead_temporary");
        auto rowType = ctx.NewCallable(pos, "StructType", std::move(fields));
        graph = ctx.ChangeChild(*graph, 0, NYql::TExprNode::TPtr(rowType));
        second.Snapshot->SetExpressions(NYql::SerializeGraph(*graph, ctx));
        const auto equal = ComparePreCboPlans(first, {second});
        UNIT_ASSERT_C(equal.Mismatch.empty(), equal.Mismatch);
        auto changedField = ctx.ChangeChild(*rowType->Child(0), 1,
            ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Uint64")}));
        graph = ctx.ChangeChild(*graph, 0, ctx.ChangeChild(*rowType, 0, std::move(changedField)));
        second.Snapshot->SetExpressions(NYql::SerializeGraph(*graph, ctx));
        UNIT_ASSERT(!ComparePreCboPlans(first, {second}).Mismatch.empty());
    }

    Y_UNIT_TEST(ValuesParametersTypesAndBindingsRemainSignificant) {
        const TVector<TCapturedPlan> first{StructuralPlan()};
        for (auto changed : {StructuralPlan(true, 15, "2"), StructuralPlan(true, 15, "1", "$other"),
                StructuralPlan(true, 15, "1", "$p", "Uint64"), StructuralPlan(true, 15, "1", "$p", "Int64", true)}) {
            UNIT_ASSERT(!ComparePreCboPlans(first, {changed}).Mismatch.empty());
        }
        auto differentColumn = StructuralPlan(true);
        differentColumn.Snapshot->MutableInfoUnits(3)->SetColumn("other_column");
        UNIT_ASSERT(!ComparePreCboPlans(first, {differentColumn}).Mismatch.empty());
        auto invalid = StructuralPlan(true);
        invalid.Snapshot->MutableColumns(0)->SetId(500);
        UNIT_ASSERT(!ComparePreCboPlans(first, {invalid}).Mismatch.empty());
    }

    Y_UNIT_TEST(OutputOrderEffectsAndOperatorStructureRemainSignificant) {
        const TVector<TCapturedPlan> first{StructuralPlan()};
        auto changed = StructuralPlan(true);
        changed.Snapshot->MutableColumns()->SwapElements(0, 1);
        UNIT_ASSERT(!ComparePreCboPlans(first, {changed}).Mismatch.empty());
        changed = StructuralPlan(true);
        changed.Snapshot->SetEffectPriority(1);
        UNIT_ASSERT(!ComparePreCboPlans(first, {changed}).Mismatch.empty());
        changed = StructuralPlan(true);
        changed.Snapshot->MutableOperators(1)->MutableSort()->AddKeys()->SetId(3);
        UNIT_ASSERT(!ComparePreCboPlans(first, {changed}).Mismatch.empty());
    }

    Y_UNIT_TEST(FrontendFallbackIsRecordedSeparatelyFromPlans) {
        TPreCboPlanCapture capture;
        UNIT_ASSERT_VALUES_EQUAL(capture.GetFrontend(), "unknown");
        capture.OnFrontendSelected(false, "unsupported syntax");
        capture.OnFrontendSelected(false);
        UNIT_ASSERT_VALUES_EQUAL(capture.GetFrontend(), "fallback");
        UNIT_ASSERT_VALUES_EQUAL(capture.GetFallbackReason(), "unsupported syntax");
        UNIT_ASSERT(capture.GetPlans().empty());
        TPreCboPlanCapture retry;
        retry.OnFrontendSelected(true);
        retry.OnFrontendSelected(false);
        UNIT_ASSERT_VALUES_EQUAL(retry.GetFrontend(), "fallback");
        UNIT_ASSERT_STRING_CONTAINS(retry.GetFallbackReason(), "retried");
    }
}

} // namespace NKikimr::NKqp
