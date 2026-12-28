#include <ydb/core/formats/arrow/program/assign_const.h>
#include <ydb/core/formats/arrow/program/assign_internal.h>
#include <ydb/core/formats/arrow/program/execution.h>
#include <ydb/core/formats/arrow/program/filter.h>
#include <ydb/core/formats/arrow/program/graph_optimization.h>
#include <ydb/core/formats/arrow/program/projection.h>
#include <ydb/core/formats/arrow/program/short_circuit_logic.h>

#include <ydb/library/formats/arrow/helpers/array.h>

#include <yql/essentials/core/arrow_kernels/registry/registry.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NArrow::NSSA {
namespace {

using EOperation = NKernels::EOperation;
using EBinaryOp = NYql::TKernelRequestBuilder::EBinaryOp;
using NKernels::UInt8VecToArray;

enum class EConsumer {
    Filter,
    Not,
    Xor,
    Projection,
    FilterAndProjection,
};

void CheckCoalesce(const std::vector<EOperation>& operations, const EConsumer consumer,
    const std::vector<std::optional<ui8>>& expectedRows, const bool expectCoalesce) {
    auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry())->Clone();
    NMiniKQL::FillStaticModules(*registry);
    NYql::TExprContext ctx;
    const auto* boolType = ctx.MakeType<NYql::TDataExprType>(NYql::EDataSlot::Bool);
    const auto* blockBool = ctx.MakeType<NYql::TBlockExprType>(boolType);
    const auto* blockOptionalBool = ctx.MakeType<NYql::TBlockExprType>(ctx.MakeType<NYql::TOptionalExprType>(boolType));
    const auto* scalarBool = ctx.MakeType<NYql::TScalarExprType>(boolType);
    NYql::TKernelRequestBuilder request(*registry);
    const auto coalesceIndex = request.AddBinaryOp(EBinaryOp::Coalesce, blockOptionalBool, scalarBool, blockBool);
    const auto notIndex = request.AddUnaryOp(NYql::TKernelRequestBuilder::EUnaryOp::Not, blockOptionalBool, blockOptionalBool);
    const auto xorIndex = request.AddBinaryOp(EBinaryOp::Xor, blockOptionalBool, scalarBool, blockOptionalBool);
    const auto kernels = NYql::LoadKernels(request.Serialize(), *registry, NMiniKQL::GetBuiltinFactory());

    auto schema = arrow::schema({ arrow::field("p", arrow::uint8()), arrow::field("q", arrow::uint8()),
        arrow::field("id", arrow::uint8()) });
    TSchemaColumnResolver resolver(schema);
    NGraph::NOptimization::TGraph::TBuilder builder(resolver);
    builder.Add(std::make_shared<TConstProcessor>(std::make_shared<arrow::UInt8Scalar>(0), 4));
    builder.Add(std::make_shared<TConstProcessor>(std::make_shared<arrow::UInt8Scalar>(1), 5));
    ui32 resultId = 6;
    const auto addKernel = [&](const ui32 index, const std::vector<ui32>& inputs, const ui32 output,
                               const std::shared_ptr<IKernelLogic>& logic) {
        const auto& kernel = *kernels.at(index);
        auto function = std::make_shared<arrow::compute::ScalarFunction>(
            "test_kernel", arrow::compute::Arity(inputs.size()), nullptr);
        UNIT_ASSERT(kernel.signature);
        UNIT_ASSERT(function->AddKernel(kernel).ok());
        builder.Add(TCalculationProcessor::Build(TColumnChainInfo::BuildVector(inputs), TColumnChainInfo(output),
            std::make_shared<TKernelFunction>(function), logic).DetachResult());
    };
    addKernel(coalesceIndex, { 1, 4 }, resultId, std::make_shared<TCoalesceKernelLogic>(*kernels.at(coalesceIndex)));
    for (ui32 i = 0; i < operations.size(); ++i) {
        const ui32 rhs = i == 0 ? 2 : (operations[i] == EOperation::And ? 5 : 4);
        builder.Add(std::make_shared<TShortCircuitLogicProcessor>(
            TColumnChainInfo::BuildVector({ resultId, rhs }), TColumnChainInfo(resultId + 1), operations[i]));
        ++resultId;
    }
    const ui32 expressionId = resultId;
    if (consumer == EConsumer::Not) {
        addKernel(notIndex, { resultId }, resultId + 1, std::make_shared<TSimpleKernelLogic>());
        ++resultId;
    } else if (consumer == EConsumer::Xor) {
        addKernel(xorIndex, { resultId, 5 }, resultId + 1, std::make_shared<TSimpleKernelLogic>((ui32)EBinaryOp::Xor));
        ++resultId;
    } else if (consumer == EConsumer::FilterAndProjection) {
        // All rows pass the filter, while the AND result is also returned to the caller.
        builder.Add(std::make_shared<TShortCircuitLogicProcessor>(
            TColumnChainInfo::BuildVector({ resultId, 5 }), TColumnChainInfo(resultId + 1), EOperation::Or));
        ++resultId;
    }
    const bool projectExpression = consumer == EConsumer::Projection || consumer == EConsumer::FilterAndProjection;
    if (consumer != EConsumer::Projection) {
        builder.Add(std::make_shared<TFilterProcessor>(resultId));
    }
    builder.Add(std::make_shared<TProjectionProcessor>(
        TColumnChainInfo::BuildVector(projectExpression ? std::vector<ui32>{ 3, expressionId } : std::vector<ui32>{ 3 })));
    auto graph = builder.Finish().DetachResult();

    // p and q are the nullable comparison results in COALESCE(p, false) AND q.
    // Cover the complete three-valued truth table, including p = NULL, q = true.
    TSimpleDataSource data;
    data.AddBlob(1, "", UInt8VecToArray({ std::nullopt, std::nullopt, std::nullopt, 0, 0, 0, 1, 1, 1 }));
    data.AddBlob(2, "", UInt8VecToArray({ std::nullopt, 0, 1, std::nullopt, 0, 1, std::nullopt, 0, 1 }));
    data.AddBlob(3, "", UInt8VecToArray({ 0, 1, 2, 3, 4, 5, 6, 7, 8 }));
    auto resources = graph->Apply(data, std::make_unique<TAccessorsCollection>(9)).DetachResult();
    const auto rows = arrow::Concatenate(resources->GetAccessorVerified(3)->GetChunkedArray()->chunks()).ValueOrDie();
    UNIT_ASSERT_C(rows->Equals(*UInt8VecToArray(expectedRows)), rows->ToString());
    if (projectExpression) {
        const auto values = arrow::Concatenate(
            resources->GetAccessorVerified(expressionId)->GetChunkedArray()->chunks()).ValueOrDie();
        UNIT_ASSERT_C(values->Equals(*UInt8VecToArray({ 0, 0, 0, 0, 0, 0, std::nullopt, 0, 1 })), values->ToString());
    }

    ui32 coalesceCount = 0;
    for (const auto& [_, node] : graph->GetNodes()) {
        if (node->GetProcessor()->GetProcessorType() == EProcessorType::Calculation) {
            const auto calc = std::static_pointer_cast<TCalculationProcessor>(node->GetProcessor());
            if (calc->GetKernelLogic()->GetYqlOperationId() == (ui32)EBinaryOp::Coalesce) {
                ++coalesceCount;
            }
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(coalesceCount, expectCoalesce ? 1 : 0);
}

} // namespace

Y_UNIT_TEST_SUITE(CoalesceGraphOptimization) {
    Y_UNIT_TEST(AndUnderNotPreservesNullRows) {
        CheckCoalesce({ EOperation::And }, EConsumer::Not, { 0, 1, 2, 3, 4, 5, 7 }, true);
    }

    Y_UNIT_TEST(AndUnderXorPreservesNullRows) {
        CheckCoalesce({ EOperation::And }, EConsumer::Xor, { 0, 1, 2, 3, 4, 5, 7 }, true);
    }

    Y_UNIT_TEST(NestedAndUnderNotPreservesNullRows) {
        CheckCoalesce({ EOperation::And, EOperation::And }, EConsumer::Not, { 0, 1, 2, 3, 4, 5, 7 }, true);
    }

    Y_UNIT_TEST(AndOrUnderNotPreservesNullRows) {
        CheckCoalesce({ EOperation::And, EOperation::Or }, EConsumer::Not, { 0, 1, 2, 3, 4, 5, 7 }, true);
    }

    Y_UNIT_TEST(ProjectedAndPreservesValues) {
        CheckCoalesce({ EOperation::And }, EConsumer::Projection, { 0, 1, 2, 3, 4, 5, 6, 7, 8 }, true);
    }

    Y_UNIT_TEST(SharedAndPreservesValues) {
        CheckCoalesce({ EOperation::And }, EConsumer::FilterAndProjection, { 0, 1, 2, 3, 4, 5, 6, 7, 8 }, true);
    }

    Y_UNIT_TEST(DirectFilterRemovesCoalesce) {
        CheckCoalesce({}, EConsumer::Filter, { 6, 7, 8 }, false);
    }

    Y_UNIT_TEST(AndFilterRemovesCoalesce) {
        CheckCoalesce({ EOperation::And }, EConsumer::Filter, { 8 }, false);
    }

    Y_UNIT_TEST(NestedAndFilterRemovesCoalesce) {
        CheckCoalesce({ EOperation::And, EOperation::And }, EConsumer::Filter, { 8 }, false);
    }
}

} // namespace NKikimr::NArrow::NSSA
