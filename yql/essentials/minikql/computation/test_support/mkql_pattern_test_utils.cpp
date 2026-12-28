#include "mkql_pattern_test_utils.h"

#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>

namespace NKikimr::NMiniKQL::NTest {

namespace {

constexpr ui64 CyclicUint64ValueAt(ui64 index) {
    constexpr ui64 Offset = 124'515;
    constexpr ui64 Modulus = 6'740'234;
    return (index + Offset) % Modulus;
}

} // namespace

TVector<ui64> MakeCyclicUint64FlowInput(size_t count) {
    TVector<ui64> values(Reserve(count));
    for (size_t index = 0; index < count; ++index) {
        values.push_back(CyclicUint64ValueAt(index));
    }
    return values;
}

TComputationNodeFactory GetListTestFactory() {
    return [](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        if (callable.GetType()->GetName() == "TestList") {
            return new TExternalComputationNode(ctx.Mutables);
        }
        return GetBuiltinFactory()(callable, ctx);
    };
}

TRuntimeNode CreateFlow(TProgramBuilder& pb, size_t vecSize, TCallable* list) {
    if (list) {
        return pb.ToFlow(TRuntimeNode(list, /*isImmediate=*/false), {});
    } else {
        std::vector<const TRuntimeNode> arr;
        arr.reserve(vecSize);
        for (ui64 i = 0; i < vecSize; ++i) {
            arr.push_back(NTest::ConvertValueToLiteralNode(pb, CyclicUint64ValueAt(i)));
        }
        TArrayRef<const TRuntimeNode> arrRef(std::move(arr));
        return pb.ToFlow(pb.AsList(arrRef), {});
    }
}

template <>
TRuntimeNode CreateFilter<false>(TProgramBuilder& pb, size_t vecSize, TCallable* list) {
    auto flow = CreateFlow(pb, vecSize, list);

    auto handler = [&](TRuntimeNode node) -> TRuntimeNode {
        return pb.AggrEquals(
            pb.Mod(node, NTest::ConvertValueToLiteralNode(pb, TMaybe<ui64>(Uint64FlowFilterDivisor))),
            NTest::ConvertValueToLiteralNode(pb, TMaybe<ui64>(0)));
    };
    return pb.Filter(flow, handler);
}

template <>
TRuntimeNode CreateFilter<true>(TProgramBuilder& pb, size_t vecSize, TCallable* list) {
    auto flow = CreateFlow(pb, vecSize, list);

    auto handler = [&](TRuntimeNode::TList node) -> TRuntimeNode {
        return pb.AggrEquals(
            pb.Mod(node.front(), NTest::ConvertValueToLiteralNode(pb, TMaybe<ui64>(Uint64FlowFilterDivisor))),
            NTest::ConvertValueToLiteralNode(pb, TMaybe<ui64>(0)));
    };
    return pb.NarrowMap(
        pb.WideFilter(
            pb.ExpandMap(flow,
                         [&](TRuntimeNode item) -> TRuntimeNode::TList { return {item}; }),
            handler),
        [&](TRuntimeNode::TList items) -> TRuntimeNode { return items.front(); });
}

} // namespace NKikimr::NMiniKQL::NTest
