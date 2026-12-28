#include "mkql_computation_node_ut.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/mkql_alloc.h>

namespace NKikimr::NMiniKQL {

Y_UNIT_TEST_SUITE(TMiniKQLWithContextTest) {
Y_UNIT_TEST_LLVM(TestWideAggValues) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    const TVector<i64> values = {0, 1};
    const auto input = NTest::ConvertValueToLiteralNode(pb, values);
    const auto wide = pb.ExpandMap(pb.ToFlow(input, {}), [](TRuntimeNode item) -> TRuntimeNode::TList {
        return {item};
    });
    const auto scoped = pb.WithContext(wide, "Agg");
    const auto result = pb.Collect(pb.NarrowMap(scoped, [](TRuntimeNode::TList items) {
        return items.front();
    }));
    const auto graph = setup.BuildGraph(result);
    const auto previousContext = TlsAllocState->CurrentContext;
    AssertUnboxedValueElementEqual(graph->GetValue(), values);
    UNIT_ASSERT(TlsAllocState->CurrentContext == previousContext);
}
} // Y_UNIT_TEST_SUITE(TMiniKQLWithContextTest)

} // namespace NKikimr::NMiniKQL
