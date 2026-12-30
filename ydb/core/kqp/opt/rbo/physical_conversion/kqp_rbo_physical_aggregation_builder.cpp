#include "kqp_rbo_physical_aggregation_builder.h"
#include "kqp_rbo_physical_convertion_utils.h"

#include <ydb/library/yql/dq/type_ann/dq_native_aggregation.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>

using namespace NYql::NNodes;
using namespace NKikimr;
using namespace NKikimr::NKqp;

TExprNode::TPtr TPhysicalAggregationBuilder::BuildCountAggregationInitialStateForOptionalType(TExprNode::TPtr lambdaArg) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("AggrCountInit")
            .Add(0, lambdaArg)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildCountAggregationInitialState() {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("Uint64")
            .Atom(0, "1")
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode) {
    if (Aggregate.GetAggregationPhase() == EOpPhase::Final) {
        return lambdaArg;
    }

    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    // clang-format off
    return Ctx.Builder(Pos)
        .List()
            .Callable(0, "SafeCast")
                .Add(0, lambdaArg)
                .Add(1, dataTypeForAccumulator)
            .Seal()
            .Callable(1, "Uint64")
                .Atom(0, "1")
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::GetDecimalDataType(const TTypeAnnotationNode* typeNode, bool keepOriginalPrecision) const {
    Y_ENSURE(IsDecimalType(typeNode), "Type is not a Decimal");
    const auto decimalType = GetDecimalType(typeNode);
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("DataType")
            .Atom(0, "Decimal")
             // 35 is used for accumulator.
            .Atom(1, keepOriginalPrecision ? decimalType.Precision : "35")
            .Atom(2, decimalType.Scale)
        .Seal()
    .Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::GetDataTypeForAccumulator(const TTypeAnnotationNode* typeNode, bool keepOriginalPrecision) const {
    if (IsDecimalType(typeNode)) {
        return GetDecimalDataType(typeNode, keepOriginalPrecision);
    }

    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("DataType")
            .Atom(0, "Double")
        .Seal()
    .Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationInitialStateForOptionalType(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode) {
    if (Aggregate.GetAggregationPhase() == EOpPhase::Final) {
        // Already tuple
        return lambdaArg;
    }

    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArg)
            .Lambda(1)
                .Param("arg")
                .Callable(0, "Just")
                    .List(0)
                        .Callable(0, "SafeCast")
                            .Arg(0, "arg")
                            .Add(1, dataTypeForAccumulator)
                        .Seal()
                        .Callable(1, "Uint64")
                            .Atom(0, "1")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Callable(2, "Nothing")
                .Callable(0, "OptionalType")
                    .Callable(0, "TupleType")
                        .Add(0, dataTypeForAccumulator)
                        .Callable(1, "DataType")
                            .Atom(0, "Uint64")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Decimals not supported for variance");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);

    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    // Create a tuple.
    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        // clang-format off
        return Ctx.Builder(Pos)
            .List()
                .Callable(0, "SafeCast")
                    .Add(0, lambdaArg)
                    .Add(1, dataTypeForAccumulator)
                .Seal()
                .Callable(1, "Double")
                    .Atom(0, "1")
                .Seal()
                .Callable(2, "Double")
                    .Atom(0, "0")
                .Seal()
            .Seal().Build();
        // clang-format on
    }

    // Already tuple.
    return lambdaArg;
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationInitialStateOptionalType(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Decimals not supported for variance.");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);

    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        TExprNodeList tupleTypes{dataTypeForAccumulator, dataTypeForAccumulator, dataTypeForAccumulator};
        // clang-format off
        return Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArg)
                .Lambda(1)
                    .Param("init_param")
                    .Callable(0, "Just")
                        .List(0)
                            .Callable(0, "SafeCast")
                                .Arg(0, "init_param")
                                .Add(1, dataTypeForAccumulator)
                            .Seal()
                            .Callable(1, "Double")
                                .Atom(0, "1")
                            .Seal()
                            .Callable(2, "Double")
                                .Atom(0, "0")
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Callable(2, "Nothing")
                    .Callable(0, "OptionalType")
                        .Callable(0, "TupleType")
                            .Add(std::move(tupleTypes))
                        .Seal()
                    .Seal()
                .Seal()
            .Seal().Build();
        // clang-format on
    }

    return lambdaArg;
}

TExprNode::TPtr TPhysicalAggregationBuilder::GetDataTypeForSumAggregation(const TTypeAnnotationNode* itemType) const {
    Y_ENSURE(itemType);
    const auto* type = itemType;
    if (itemType->IsOptionalOrNull()) {
        type = itemType->Cast<TOptionalExprType>()->GetItemType();
    }

    Y_ENSURE(type->GetKind() == ETypeAnnotationKind::Data);
    if (IsDecimalType(type)) {
        return GetDecimalDataType(type);
    }

    const auto* dataType = type->Cast<TDataExprType>();
    TString typeName = TString(dataType->GetName());
    if (NYql::IsDataTypeSigned(dataType->GetSlot())) {
        typeName = "Int64";
    } else if (NYql::IsDataTypeUnsigned(dataType->GetSlot())) {
        typeName = "Uint64";
    }

    // clang-format on
    return Ctx.Builder(Pos)
        .Callable("DataType")
            .Atom(0, typeName)
        .Seal()
    .Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::CastToSumType(TExprNode::TPtr value, const TTypeAnnotationNode* itemType) const {
    // clang-format off
    auto result = Ctx.Builder(Pos)
        .Callable("SafeCast")
            .Add(0, value)
            .Add(1, GetDataTypeForSumAggregation(itemType))
        .Seal().Build();
    // clang-format on

    // AggrAdd of intervals may overflow, so the sum is optional even for a non optional input,
    // and AggrAdd requires both operands to have the same type.
    const TTypeAnnotationNode* sumType = nullptr;
    Y_ENSURE(NYql::GetSumResultType(Pos, *itemType, sumType, Ctx), "Unsupported type for sum aggregation function");
    if (sumType->IsOptionalOrNull() && !itemType->IsOptionalOrNull()) {
        result = Ctx.NewCallable(Pos, "Just", {std::move(result)});
    }
    return result;
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildSumAggregationInitialState(TExprNode::TPtr lambdaArg, const TTypeAnnotationNode* itemType) {
    return CastToSumType(std::move(lambdaArg), itemType);
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildCountAggregationUpdateStateForOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("AggrCountUpdate")
            .Add(0, lambdaArgField)
            .Add(1, lambdaArgState)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildCountAggregationUpdateState(TExprNode::TPtr lambdaArgState) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("Inc")
            .Add(0, lambdaArgState)
    .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationUpdateStateForOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                                           const TTypeAnnotationNode* typeNode) {
    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);

    if (Aggregate.GetAggregationPhase() == EOpPhase::Final) {
        // clang-format off
        return Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArgState)
                .Lambda(1)
                    .Param("state_col_arg")
                    .Callable(0, "IfPresent")
                        .Add(0, lambdaArgField)
                        .Lambda(1)
                            .Param("input_col_arg")
                            .Callable(0, "Just")
                                .List(0)
                                    .Callable(0, "AggrAdd")
                                        .Callable(0, "Nth")
                                            .Arg(0, "state_col_arg")
                                            .Atom(1, "0")
                                        .Seal()
                                        .Callable(1, "SafeCast")
                                            .Callable(0, "Nth")
                                                .Arg(0, "input_col_arg")
                                                .Atom(1, "0")
                                            .Seal()
                                            .Add(1, dataTypeForAccumulator)
                                        .Seal()
                                    .Seal()
                                    .Callable(1, "AggrAdd")
                                        .Callable(0, "Nth")
                                            .Arg(0, "state_col_arg")
                                            .Atom(1, "1")
                                        .Seal()
                                        .Callable(1, "Nth")
                                            .Arg(0, "input_col_arg")
                                            .Atom(1, "1")
                                        .Seal()
                                    .Seal()
                                .Seal()
                            .Seal()
                        .Seal()
                        .Callable(2, "Just")
                            .Arg(0, "state_col_arg")
                        .Seal()
                    .Seal()
                .Seal()
                .Add(2, BuildAvgAggregationInitialStateForOptionalType(lambdaArgField, typeNode))
            .Seal().Build();
        // clang-format on
    }

    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArgState)
            .Lambda(1)
                .Param("state_col_arg")
                .Callable(0, "IfPresent")
                    .Add(0, lambdaArgField)
                    .Lambda(1)
                        .Param("input_col_arg")
                        .Callable(0, "Just")
                            .List(0)
                                .Callable(0, "AggrAdd")
                                    .Callable(0, "Nth")
                                        .Arg(0, "state_col_arg")
                                        .Atom(1, "0")
                                    .Seal()
                                    .Callable(1, "SafeCast")
                                        .Arg(0, "input_col_arg")
                                        .Add(1, dataTypeForAccumulator)
                                    .Seal()
                                .Seal()
                                .Callable(1, "Inc")
                                    .Callable(0, "Nth")
                                        .Arg(0, "state_col_arg")
                                        .Atom(1, "1")
                                    .Seal()
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                    .Callable(2, "Just")
                        .Arg(0, "state_col_arg")
                    .Seal()
                .Seal()
            .Seal()
            .Add(2, BuildAvgAggregationInitialStateForOptionalType(lambdaArgField, typeNode))
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                            const TTypeAnnotationNode* typeNode) {
    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    // For the final phase state is tuple.
    if (Aggregate.GetAggregationPhase() == EOpPhase::Final) {
        // clang-format off
        return Ctx.Builder(Pos)
            .List()
                .Callable(0, "AggrAdd")
                    .Callable(0, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "0")
                    .Seal()
                    .Callable(1, "SafeCast")
                        .Callable(0, "Nth")
                            .Add(0, lambdaArgField)
                            .Atom(1, "0")
                        .Seal()
                        .Add(1, dataTypeForAccumulator)
                    .Seal()
                .Seal()
                .Callable(1, "AggrAdd")
                    .Callable(0, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "1")
                    .Seal()
                    .Callable(1, "Nth")
                        .Add(0, lambdaArgField)
                        .Atom(1, "1")
                    .Seal()
                .Seal()
            .Seal().Build();
        // clang-format on
    } else {
        // clang-format off
        return Ctx.Builder(Pos)
            .List()
                .Callable(0, "AggrAdd")
                    .Callable(0, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "0")
                    .Seal()
                    .Callable(1, "SafeCast")
                        .Add(0, lambdaArgField)
                        .Add(1, dataTypeForAccumulator)
                    .Seal()
                .Seal()
                .Callable(1, "Inc")
                    .Callable(0, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "1")
                    .Seal()
                .Seal()
            .Seal().Build();
        // clang-format on
    }
}

TExprNode::TPtr TPhysicalAggregationBuilder::GetNth(TExprNode::TPtr input, TString&& offset) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("Nth")
            .Add(0, input)
            .Atom(1, offset)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceUpdateComputeIntermediate(TExprNode::TPtr fieldArg, TExprNode::TPtr prevCounter, TExprNode::TPtr mean,
                                                                                    TExprNode::TPtr aggState, const TTypeAnnotationNode* typeNode) {
    // clang-format off
    auto delta = Ctx.Builder(Pos)
        .Callable("-")
            .Callable(0, "SafeCast")
                .Add(0, fieldArg)
                .Add(1, GetDataTypeForAccumulator(typeNode))
            .Seal()
            .Add(1, mean)
        .Seal().Build();

    auto currentCounter = Ctx.Builder(Pos)
        .Callable("Inc")
            .Add(0, prevCounter)
        .Seal().Build();

    auto newMean = Ctx.Builder(Pos)
        .Callable("AggrAdd")
            .Add(0, mean)
            .Callable(1, "/")
                .Add(0, delta)
                .Add(1, currentCounter)
            .Seal()
        .Seal().Build();

    auto newAggState = Ctx.Builder(Pos)
        .Callable("AggrAdd")
            .Add(0, aggState)
            .Callable(1, "/")
                .Callable(0, "*")
                    .Callable(0, "*")
                        .Add(0, delta)
                        .Add(1, delta)
                    .Seal()
                    .Add(1, prevCounter)
                .Seal()
                .Add(1, currentCounter)
            .Seal()
        .Seal().Build();

    return Ctx.Builder(Pos)
        .List()
            .Add(0, newMean)
            .Add(1, currentCounter)
            .Add(2, newAggState)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceUpdateComputeFinal(TExprNode::TPtr fieldMean, TExprNode::TPtr fieldPrevCounter,
                                                                             TExprNode::TPtr fieldAggState, TExprNode::TPtr stateMean,
                                                                             TExprNode::TPtr statePrevCounter, TExprNode::TPtr stateAggState) {
    // clang-format off
    auto counter = Ctx.Builder(Pos)
        .Callable("AggrAdd")
            .Add(0, fieldPrevCounter)
            .Add(1, statePrevCounter)
        .Seal().Build();

    auto mean = Ctx.Builder(Pos)
        .Callable("-")
            .Add(0, fieldMean)
            .Add(1, stateMean)
        .Seal().Build();

    auto newMean = Ctx.Builder(Pos)
        .Callable("/")
            .Callable(0, "AggrAdd")
                .Callable(0, "*")
                    .Add(0, fieldMean)
                    .Add(1, fieldPrevCounter)
                .Seal()
                .Callable(1, "*")
                    .Add(0, stateMean)
                    .Add(1, statePrevCounter)
                .Seal()
            .Seal()
            .Add(1, counter)
        .Seal().Build();

    auto newState = Ctx.Builder(Pos)
        .Callable("AggrAdd")
            .Callable(0, "AggrAdd")
                .Add(0, fieldAggState)
                .Add(1, stateAggState)
            .Seal()
            .Callable(1, "/")
                .Callable(0, "*")
                    .Callable(0, "*")
                        .Callable(0, "*")
                            .Add(0, mean)
                            .Add(1, mean)
                        .Seal()
                        .Add(1, fieldPrevCounter)
                    .Seal()
                    .Add(1, statePrevCounter)
                .Seal()
                .Add(1, counter)
            .Seal()
        .Seal().Build();

    return Ctx.Builder(Pos)
        .List()
            .Add(0, newMean)
            .Add(1, counter)
            .Add(2, newState)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                                 const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Decimals not supported for variance.");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);

    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        auto mean = GetNth(lambdaArgState, "0");
        auto prevCounter = GetNth(lambdaArgState, "1");
        auto aggState = GetNth(lambdaArgState, "2");

        return BuildVarianceUpdateComputeIntermediate(lambdaArgField, prevCounter, mean, aggState, typeNode);
    }

    auto fieldMean = GetNth(lambdaArgField, "0");
    auto fieldPrevCounter = GetNth(lambdaArgField, "1");
    auto fieldAggState = GetNth(lambdaArgField, "2");
    auto stateMean = GetNth(lambdaArgState, "0");
    auto statePrevCounter = GetNth(lambdaArgState, "1");
    auto stateAggState = GetNth(lambdaArgState, "2");

   return BuildVarianceUpdateComputeFinal(fieldMean, fieldPrevCounter, fieldAggState, stateMean, statePrevCounter, stateAggState);
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationUpdateStateOptionalType(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                                             const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Decimals not supported for variance.");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);

    TExprNode::TPtr dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    auto stateArg = Ctx.NewArgument(Pos, "state_arg");
    auto fieldArg = Ctx.NewArgument(Pos, "field_arg");
    auto stateMean = GetNth(stateArg, "0");
    auto statePrevCounter = GetNth(stateArg, "1");
    auto stateAggState = GetNth(stateArg, "2");

    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        // clang-format off
        auto innerBody = Ctx.Builder(Pos)
            .Callable("Just")
                .Add(0, BuildVarianceUpdateComputeIntermediate(fieldArg, statePrevCounter, stateMean, stateAggState, typeNode))
            .Seal().Build();

        auto innerLambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {fieldArg}), std::move(innerBody));

        auto wrappedLambdaArgField = Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArgField)
                .Lambda(1)
                    .Param("lambda_arg_field")
                    .Callable(0, "Just")
                        .List(0)
                            .Callable(0, "SafeCast")
                                .Arg(0, "lambda_arg_field")
                                .Add(1, dataTypeForAccumulator)
                            .Seal()
                            .Callable(1, "Double")
                                .Atom(0, "1")
                            .Seal()
                            .Callable(2, "Double")
                                .Atom(0, "0")
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Callable(2, "Nothing")
                    .Callable(0, "OptionalType")
                        .Callable(0, "TupleType")
                            .Add({dataTypeForAccumulator, dataTypeForAccumulator, dataTypeForAccumulator})
                        .Seal()
                    .Seal()
                .Seal()
            .Seal().Build();

        auto outerBody = Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArgField)
                .Add(1, innerLambda)
                .Callable(2, "Just")
                    .Add(0, stateArg)
                .Seal()
            .Seal().Build();

        auto outerLambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {stateArg}), std::move(outerBody));

        return Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArgState)
                .Add(1, outerLambda)
                .Add(2, wrappedLambdaArgField)
            .Seal().Build();
        // clang-format on
    }

    auto fieldMean = GetNth(fieldArg, "0");
    auto fieldPrevCounter = GetNth(fieldArg, "1");
    auto fieldAggState = GetNth(fieldArg, "2");

    auto innerBody = Ctx.Builder(Pos)
        .Callable("Just")
            .Add(0, BuildVarianceUpdateComputeFinal(fieldMean, fieldPrevCounter, fieldAggState, stateMean, statePrevCounter, stateAggState))
        .Seal().Build();

    auto innerLambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {fieldArg}), std::move(innerBody));

    auto outerBody = Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArgField)
            .Add(1, innerLambda)
            .Add(2, lambdaArgState)
        .Seal().Build();

    auto outerLambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {stateArg}), std::move(outerBody));

    return Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArgState)
            .Add(1, outerLambda)
            .Add(2, lambdaArgField)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildSomeAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                             bool isOptional) {
    if (!isOptional) {
        return lambdaArgState;
    }

    // We just need first not null value.
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("Coalesce")
            .Add(0, lambdaArgState)
            .Add(1, lambdaArgField)
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildMinMaxByUpdateState(TExprNode::TPtr state, TExprNode::TPtr candidate,
                                                                     bool isMin, bool isOptional) {
    // Both rows and partial states contain the complete candidate. Compare
    // only the keys, retaining the current payload on a tie.
    const auto choose = [&](const TExprNode::TPtr& current, const TExprNode::TPtr& next) {
        auto currentKey = Ctx.NewCallable(Pos, "Member", {current, Ctx.NewAtom(Pos, "key")});
        auto nextKey = Ctx.NewCallable(Pos, "Member", {next, Ctx.NewAtom(Pos, "key")});
        if (!isMin) {
            std::swap(currentKey, nextKey);
        }
        auto better = Ctx.NewCallable(Pos, "AggrLess", {nextKey, currentKey});
        return Ctx.NewCallable(Pos, "If", {better, next, current});
    };
    if (!isOptional) {
        return choose(state, candidate);
    }

    auto current = Ctx.NewArgument(Pos, "current");
    auto next = Ctx.NewArgument(Pos, "next");
    auto merge = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {current, next}),
        Ctx.NewCallable(Pos, "Just", {choose(current, next)}));
    return Ctx.NewCallable(Pos, "IfPresent", {state, candidate, merge, Ctx.NewCallable(Pos, "Coalesce", {state, candidate})});
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildSumAggregationUpdateState(TExprNode::TPtr lambdaArgState, TExprNode::TPtr lambdaArgField,
                                                                            const TTypeAnnotationNode* itemType) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("AggrAdd")
            .Add(0, lambdaArgState)
            .Add(1, CastToSumType(lambdaArgField, itemType))
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationFinishStateForOptionalType(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode) {
    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        return lambdaArgState;
    }

    // Finally we need an original precision.
    auto dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode, /*keepOriginalPrecision=*/true);
    if (IsDecimalType(typeNode)) {
        // Cast to original precision.
        // clang-format off
        return Ctx.Builder(Pos)
            .Callable("IfPresent")
                .Add(0, lambdaArgState)
                .Lambda(1)
                    .Param("arg")
                    .Callable(0, "Just")
                        .Callable(0, "SafeCast")
                            .Callable(0, "DecimalDiv")
                                .Callable(0, "Nth")
                                    .Arg(0, "arg")
                                    .Atom(1, "0")
                                .Seal()
                                .Callable(1, "Nth")
                                    .Arg(0, "arg")
                                    .Atom(1, "1")
                                .Seal()
                            .Seal()
                            .Add(1, dataTypeForAccumulator)
                        .Seal()
                    .Seal()
                .Seal()
                .Callable(2, "Nothing")
                    .Callable(0, "OptionalType")
                        .Add(0, dataTypeForAccumulator)
                    .Seal()
                .Seal()
            .Seal().Build();
        // clang-format on
    }

    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArgState)
            .Lambda(1)
                .Param("arg")
                .Callable(0, "Just")
                    .Callable(0, "Div")
                        .Callable(0, "Nth")
                            .Arg(0, "arg")
                            .Atom(1, "0")
                        .Seal()
                        .Callable(1, "Nth")
                            .Arg(0, "arg")
                            .Atom(1, "1")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Callable(2, "Nothing")
                .Callable(0, "OptionalType")
                    .Add(0, dataTypeForAccumulator)
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceFinishCompute(TExprNode::TPtr counter, TExprNode::TPtr aggState) {
    // clang-format off
    TExprNode::TPtr sqrt = Ctx.Builder(Pos)
        .Callable("Udf")
            .Atom(0, "Math.Sqrt")
            .Callable(1, "Void").Seal()
            .Callable(2, "VoidType").Seal()
            .Atom(3, "")
            .Callable(4, "CallableType")
                .List(0).Seal()
                .List(1)
                    .Callable(0, "DataType")
                        .Atom(0, "Double")
                    .Seal()
                .Seal()
                .List(2)
                    .Callable(0, "DataType")
                        .Atom(0, "Double")
                    .Seal()
                    .Atom(1, "")
                    .Atom(2, "1")
                .Seal()
            .Seal()
            .Callable(5, "VoidType").Seal()
            .Atom(6, "")
        .Seal().Build();

    return Ctx.Builder(Pos)
        .Callable("Apply")
            .Add(0, sqrt)
            .Callable(1, "/")
                .Add(0, aggState)
                .Callable(1, "Dec")
                    .Add(0, counter)
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationFinishState(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Variance for decimals is not supported.");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);

    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        return lambdaArgState;
    }

    auto counter = GetNth(lambdaArgState, "1");
    auto aggState = GetNth(lambdaArgState, "2");

    return BuildVarianceFinishCompute(counter, aggState);
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildVarianceAggregationFinishStateOptionalType(TExprNode::TPtr lambdaArgState,
                                                                                             const TTypeAnnotationNode* typeNode) {
    Y_ENSURE(!IsDecimalType(typeNode), "Variance for decimals is not supported.");
    Y_ENSURE(Aggregate.GetAggregationPhase() != EOpPhase::Undefined);
    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        return lambdaArgState;
    }

    auto dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode);
    auto stateArg = Ctx.NewArgument(Pos, "state_arg");
    auto counter = GetNth(stateArg, "1");
    auto aggState = GetNth(stateArg, "2");

    auto apply = BuildVarianceFinishCompute(counter, aggState);

    // clang-format off
    auto body = Ctx.Builder(Pos)
        .Callable("Just")
            .Add(0, apply)
        .Seal().Build();

    auto lambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {stateArg}), std::move(body));

    return Ctx.Builder(Pos)
        .Callable("IfPresent")
            .Add(0, lambdaArgState)
            .Add(1, lambda)
            .Callable(2, "Nothing")
                .Callable(0, "OptionalType")
                    .Add(0, dataTypeForAccumulator)
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildAvgAggregationFinishState(TExprNode::TPtr lambdaArgState, const TTypeAnnotationNode* typeNode) {
    if (Aggregate.GetAggregationPhase() == EOpPhase::Intermediate) {
        return lambdaArgState;
    }

    auto dataTypeForAccumulator = GetDataTypeForAccumulator(typeNode, /*isFinishState=*/true);
    if (IsDecimalType(typeNode)) {
        // Convert to original precision.
        // clang-format off
        return Ctx.Builder(Pos)
            .Callable("SafeCast")
                .Callable(0, "DecimalDiv")
                    .Callable(0, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "0")
                    .Seal()
                    .Callable(1, "Nth")
                        .Add(0, lambdaArgState)
                        .Atom(1, "1")
                    .Seal()
                .Seal()
                .Add(1, dataTypeForAccumulator)
            .Seal()
        .Build();
        // clang-format on
    }

    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("Div")
            .Callable(0, "Nth")
                .Add(0, lambdaArgState)
                .Atom(1, "0")
            .Seal()
            .Callable(1, "Nth")
                .Add(0, lambdaArgState)
                .Atom(1, "1")
            .Seal()
        .Seal().Build();
    // clang-format on
}

// This lambda returns are keys for following aggregation.
// It has arguments in the following orders - inputs.
TExprNode::TPtr TPhysicalAggregationBuilder::BuildKeyExtractorLambda(const TVector<TString>& keyFields, const TVector<TString>& inputColumns) {
    // At fitst generate a lambda args, the size of args is equal to number of input columns.
    THashMap<TString, ui32> lambdaArgsMap;
    TVector<TExprNode::TPtr> lambdaArgs;
    for (ui32 i = 0; i < inputColumns.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(i)));
        lambdaArgsMap.insert({inputColumns[i], i});
    }

    TVector<TExprNode::TPtr> lambdaResults;
    for (ui32 i = 0; i < keyFields.size(); ++i) {
        auto it = lambdaArgsMap.find(keyFields[i]);
        Y_ENSURE(it != lambdaArgsMap.end());
        lambdaResults.push_back(lambdaArgs[it->second]);
    }

    // Create a wide lambda - lambda with multiple outputs.
    return Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, std::move(lambdaArgs)), std::move(lambdaResults));
}

// This lambdas initializes initial state for aggregation.
// It has arguments in the following order - keys, inputs.
TExprNode::TPtr TPhysicalAggregationBuilder::BuildInitHandlerLambda(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
                                                                    const TVector<TPhysicalAggregationTraits>& aggTraitsList) {
    ui32 lambdaArgsCounter = 0;
    THashMap<TString, ui32> lambdaArgsMap;
    TVector<TExprNode::TPtr> lambdaArgs;
    for (ui32 i = 0; i < keyFields.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
        lambdaArgsMap.insert({keyFields[i], lambdaArgsCounter++});
    }
    for (ui32 i = 0; i < inputFields.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
        lambdaArgsMap.insert({inputFields[i], lambdaArgsCounter++});
    }

    TVector<TExprNode::TPtr> lambdaResults;
    for (const auto& aggTraits : aggTraitsList) {
        const auto& aggFunction = aggTraits.AggFunc;
        // No init state for distinct.
        if (aggFunction == "distinct") {
            continue;
        }

        const auto isOptional = aggTraits.InputItemType->IsOptionalOrNull();
        const TTypeAnnotationNode* itemType = aggTraits.InputItemType;

        const auto& aggName = aggTraits.AggFieldName;
        auto it = lambdaArgsMap.find(aggName);
        Y_ENSURE(it != lambdaArgsMap.end());
        TExprNode::TPtr initState = lambdaArgs[it->second];

        if (aggFunction == "count") {
            initState = isOptional ? BuildCountAggregationInitialStateForOptionalType(initState) : BuildCountAggregationInitialState();
        } else if (aggFunction == "avg") {
            initState = isOptional ? BuildAvgAggregationInitialStateForOptionalType(initState, itemType) : BuildAvgAggregationInitialState(initState, itemType);
        } else if (aggFunction == "sum") {
            initState = BuildSumAggregationInitialState(initState, itemType);
        } else if (aggFunction == "variance_1_1") {
            initState =
                isOptional ? BuildVarianceAggregationInitialStateOptionalType(initState, itemType) : BuildVarianceAggregationInitialState(initState, itemType);
        }
        lambdaResults.push_back(initState);
    }

    // Create a wide lambda - lambda with multiple outputs.
    return Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, std::move(lambdaArgs)), std::move(lambdaResults));
}

// This lambda performs an aggregation.
// It has arguments in the following order - keys, inputs, states.
TExprNode::TPtr TPhysicalAggregationBuilder::BuildUpdateHandlerLambda(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
                                                                      const TVector<TPhysicalAggregationTraits>& aggTraitsList, bool isDistinct) {
    ui32 lambdaArgsCounter = 0;
    TVector<TExprNode::TPtr> lambdaArgs;
    THashMap<TString, ui32> lambdaArgsMap;
    for (ui32 i = 0; i < keyFields.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
        lambdaArgsMap.insert({keyFields[i], lambdaArgsCounter++});
    }
    for (ui32 i = 0; i < inputFields.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
        lambdaArgsMap.insert({inputFields[i], lambdaArgsCounter++});
    }

    if (!isDistinct) {
        for (ui32 i = 0; i < aggTraitsList.size(); ++i) {
            lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
            lambdaArgsMap.insert({aggTraitsList[i].StateFieldName, lambdaArgsCounter++});
        }
    }

    TVector<TExprNode::TPtr> lambdaResults;
    for (const auto& aggTraits : aggTraitsList) {
        const auto& aggFunction = aggTraits.AggFunc;
        // No update state for distinct.
        if (aggFunction == "distinct") {
            continue;
        }

        const auto& fieldName = aggTraits.AggFieldName;
        const auto& stateName = aggTraits.StateFieldName;
        const bool isOptional = aggTraits.InputItemType->IsOptionalOrNull();
        const TTypeAnnotationNode* itemType = aggTraits.InputItemType;
        TExprNode::TPtr updateState;

        auto it = lambdaArgsMap.find(fieldName);
        Y_ENSURE(it != lambdaArgsMap.end(), TStringBuilder() << "Cannot find a field name: " << fieldName);
        TExprNode::TPtr lambdaArgField = lambdaArgs[it->second];

        it = lambdaArgsMap.find(stateName);
        Y_ENSURE(it != lambdaArgsMap.end(), TStringBuilder() << "Cannot find state name: " << stateName);
        TExprNode::TPtr lambdaArgState = lambdaArgs[it->second];

        if (aggFunction == "count") {
            updateState =
                isOptional ? BuildCountAggregationUpdateStateForOptionalType(lambdaArgState, lambdaArgField) : BuildCountAggregationUpdateState(lambdaArgState);
        } else if (aggFunction == "avg") {
            updateState = isOptional ? BuildAvgAggregationUpdateStateForOptionalType(lambdaArgState, lambdaArgField, itemType)
                                     : BuildAvgAggregationUpdateState(lambdaArgState, lambdaArgField, itemType);
        } else if (aggFunction == "sum") {
            updateState = BuildSumAggregationUpdateState(lambdaArgState, lambdaArgField, aggTraits.InputItemType);
        } else if (aggFunction == "some") {
            updateState = BuildSomeAggregationUpdateState(lambdaArgState, lambdaArgField, isOptional);
        } else if (aggFunction == "min_by" || aggFunction == "max_by") {
            updateState = BuildMinMaxByUpdateState(lambdaArgState, lambdaArgField, aggFunction == "min_by", isOptional);
        } else if (aggFunction == "variance_1_1") {
            updateState = isOptional ? BuildVarianceAggregationUpdateStateOptionalType(lambdaArgState, lambdaArgField, aggTraits.InputItemType)
                                     : BuildVarianceAggregationUpdateState(lambdaArgState, lambdaArgField, aggTraits.InputItemType);

        } else {
            auto it = AggregationFunctionToAggregationCallable.find(aggFunction);
            Y_ENSURE(it != AggregationFunctionToAggregationCallable.end());
            const auto& physicalAggregationFunctionName = it->second;
            // clang-format off
            updateState = Ctx.Builder(Pos)
                .Callable(physicalAggregationFunctionName)
                    .Add(0, lambdaArgField)
                    .Add(1, lambdaArgState)
                .Seal().Build();
            // clang-format on
        }
        lambdaResults.push_back(updateState);
    }

    return Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, std::move(lambdaArgs)), std::move(lambdaResults));
}

// This lambda returns aggregation result.
// It has arguments in the following order - keys, states.
TExprNode::TPtr TPhysicalAggregationBuilder::BuildFinishHandlerLambda(const TVector<TString>& keyFields,
                                                                      const TVector<TPhysicalAggregationTraits>& aggTraitsList, bool isDistinct) {
    ui32 lambdaArgsCounter = 0;
    TVector<TExprNode::TPtr> lambdaArgs;
    THashMap<TString, ui32> lambdaArgsMap;
    for (ui32 i = 0; i < keyFields.size(); ++i) {
        lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
        lambdaArgsMap.insert({keyFields[i], lambdaArgsCounter++});
    }

    const auto liveOutputs = PruneUnusedOutputs
        ? NPhysicalConvertionUtils::BuildNameSet(NPhysicalConvertionUtils::GetLiveOutputIUs(Aggregate), Names)
        : THashSet<TString>{};

    TVector<TExprNode::TPtr> lambdaResults;
    const auto addResult = [&](TExprNode::TPtr result, const TString& logicalName) {
        if (!PruneUnusedOutputs || liveOutputs.contains(logicalName)) {
            lambdaResults.push_back(std::move(result));
        }
    };

    if (isDistinct) {
        // Several result IDs may refer to one grouping key after copy
        // elimination. Emit results by their explicit mapping, not by position.
        for (const auto& traits : aggTraitsList) {
            addResult(lambdaArgs.at(lambdaArgsMap.at(traits.OriginalColName)), traits.ResultColName);
        }
    } else {
        for (const auto& key : keyFields) {
            addResult(lambdaArgs.at(lambdaArgsMap.at(key)), key);
        }
    }

    if (!isDistinct) {
        bool needOriginalDecimalType = false;
        for (ui32 i = 0; i < aggTraitsList.size(); ++i) {
            lambdaArgs.push_back(Ctx.NewArgument(Pos, "param" + ToString(lambdaArgsCounter)));
            lambdaArgsMap.insert({aggTraitsList[i].StateFieldName, lambdaArgsCounter++});
            const auto& traits = aggTraitsList[i];
            if (!needOriginalDecimalType && traits.AggFunc == "avg") {
                auto typeNode = traits.InputItemType;
                if (auto fieldType = &RemoveOptionality(*typeNode); fieldType->GetKind() == ETypeAnnotationKind::Tuple && IsDecimalType(fieldType)) {
                    needOriginalDecimalType = true;
                }
            }
        }

        THashMap<TString, const TTypeAnnotationNode*> colTypeMap;
        if (Aggregate.GetAggregationPhase() == EOpPhase::Final && needOriginalDecimalType) {
            colTypeMap = GetIntermediateAggregationInputType();
        }

        for (const auto& aggTraits : aggTraitsList) {
            const auto& aggFunction = aggTraits.AggFunc;
            const auto& stateName = aggTraits.StateFieldName;
            const auto& originalColName = aggTraits.OriginalColName;
            const bool inputIsOptional = aggTraits.InputItemType->IsOptionalOrNull();
            const bool outputIsOptional = aggTraits.OutputItemType->IsOptionalOrNull();
            const bool unwrap = aggTraits.Unwrap;
            auto typeNode = aggTraits.InputItemType;

            if (needOriginalDecimalType) {
                const auto it = colTypeMap.find(originalColName);
                Y_ENSURE(it != colTypeMap.end());
                typeNode = it->second;
            }

            const auto it = lambdaArgsMap.find(stateName);
            TExprNode::TPtr finishState = lambdaArgs[it->second];

            if (aggFunction == "avg") {
                finishState = inputIsOptional ? BuildAvgAggregationFinishStateForOptionalType(finishState, typeNode)
                                              : BuildAvgAggregationFinishState(finishState, typeNode);
            } else if (aggFunction == "variance_1_1") {
                finishState = inputIsOptional ? BuildVarianceAggregationFinishStateOptionalType(finishState, typeNode)
                                              : BuildVarianceAggregationFinishState(finishState, typeNode);
            }

            // Input is not optional, but output is optional - wraph with just.
            if (!inputIsOptional && outputIsOptional && (Aggregate.GetAggregationPhase() != EOpPhase::Intermediate)) {
                // clang-format off
                finishState = Build<TCoJust>(Ctx, Pos)
                    .Input(finishState)
                .Done().Ptr();
                // clang-format on
            // For scalar aggregation we have `coalesce` in condense.
            } else if (unwrap && !IsScalarAggregation()) {
                // clang-format off
                finishState = Build<TCoUnwrap>(Ctx, Pos)
                    .Optional(finishState)
                .Done().Ptr();
                // clang-format on
            }
            addResult(std::move(finishState), aggTraits.ResultColName);
        }
    }

    Y_ENSURE(lambdaResults.size() == (PruneUnusedOutputs ? liveOutputs.size() : Aggregate.GetOutputIUs().Size()),
        "Aggregate finish layout mismatch: " << lambdaResults.size() << " fields, " << keyFields.size()
        << " keys, " << aggTraitsList.size() << " traits, " << liveOutputs.size() << " live outputs, "
        << Aggregate.GetOutputIUs().Size() << " logical outputs, distinct=" << isDistinct);
    return Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, std::move(lambdaArgs)), std::move(lambdaResults));
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildNarrowMapForPhysicalAggregationOutput(TExprNode::TPtr input, const TVector<TString>& keyFields,
                                                                                        const TVector<TPhysicalAggregationTraits>& aggTraitsList,
                                                                                        const THashMap<TString, TString>& renameMap, bool isDistinct,
                                                                                        EOpPhase aggregationPhase) {
    TVector<TString> outputFields;
    if (!isDistinct) {
        outputFields = keyFields;
    }
    for (const auto& aggTraits : aggTraitsList) {
        outputFields.push_back(aggTraits.StateFieldName);
    }
    Y_ENSURE(outputFields.size() == Aggregate.GetOutputIUs().Size());

    if (keyFields.empty() && aggregationPhase != EOpPhase::Intermediate) {
        // clang-format off
        input = Build<TCoTake>(Ctx, Pos)
            .Input(input)
            .Count<TCoUint64>()
                .Literal<TCoAtom>()
                    .Value("1")
                .Build()
            .Build()
        .Done().Ptr();
        // clang-format on
    }

    // Keep grouping and DistinctAll keys in the combiner, but not its output.
    const auto outputs = NPhysicalConvertionUtils::BuildNameSet(
        NPhysicalConvertionUtils::GetLiveOutputIUs(Aggregate), Names);

    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("NarrowMap")
            .Add(0, input)
            .Lambda(1)
                .Params("wide_param", PruneUnusedOutputs ? outputs.size() : outputFields.size())
                .Callable(0, "AsStruct")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    ui32 outputIndex = 0;
                    for (ui32 i = 0; i < outputFields.size(); ++i) {
                        // Apply rename.
                        auto fieldName = outputFields[i];
                        auto it = renameMap.find(fieldName);
                        if (it != renameMap.end()) {
                            fieldName = it->second;
                        }
                        if (!outputs.contains(fieldName)) {
                            continue;
                        }
                        parent.List(outputIndex)
                            .Atom(0, fieldName)
                            .Arg(1, "wide_param", PruneUnusedOutputs ? outputIndex : i)
                        .Seal();
                        ++outputIndex;
                    }
                    Y_ENSURE(outputIndex == outputs.size());
                    return parent;
                })
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TVector<TString> TPhysicalAggregationBuilder::GetInputColumns() const {
    const auto& aggregationTraitsList = Aggregate.GetAggregationTraits();
    const auto& keyColumns = Aggregate.GetKeyColumns();
    TVector<TString> inputColumns;
    THashSet<TString> uniqueNames;
    // We specify the order: keys, aggtraits.
    for (const auto keyColumn : keyColumns.Items()) {
        const auto fullName = Names.Get(keyColumn);
        if (!uniqueNames.count(fullName)) {
            inputColumns.emplace_back(fullName);
            uniqueNames.insert(fullName);
        }
    }
    for (const auto output : aggregationTraitsList.Keys()) {
        const auto& aggTraits = *aggregationTraitsList.Find(output);
        const auto fullName = Names.Get(aggTraits.Input);
        if (!uniqueNames.count(fullName)) {
            inputColumns.emplace_back(fullName);
            uniqueNames.insert(fullName);
        }
    }
    return inputColumns;
}

void TPhysicalAggregationBuilder::BuildPhysicalAggregationTraits(const TVector<TString>& inputColumns, const TVector<TString>& keyFields,
                                                                 TVector<TString>& inputFields, TVector<TPhysicalAggregationTraits>& phyAggTraitsList,
                                                                 THashMap<TString, TString>& renameMap) {
    const auto& aggregationTraitsList = Aggregate.GetAggregationTraits();

    THashMap<TString, TString> inputColumnsToAggFunction;
    if (IsScalarAggregation() && Aggregate.GetInput()->GetKind() == EOperator::Aggregate) {
        const auto& inputAggTraitsList = CastOperator<TOpAggregate>(Aggregate.GetInput().Get())->GetAggregationTraits();
        for (const auto& [output, inputAggTraits] : inputAggTraitsList.Items()) {
            inputColumnsToAggFunction.insert({Names.Get(output), inputAggTraits.AggFunction});
        }
    }

    THashMap<TString, TVector<std::tuple<TString, TString, const TTypeAnnotationNode*, const TTypeAnnotationNode*, bool>>> aggColumns;
    for (const auto output : aggregationTraitsList.Keys()) {
        const auto& aggregationTraits = *aggregationTraitsList.Find(output);
        const TString originalColName = Names.Get(aggregationTraits.Input);
        const TString resultColName = Names.Get(output);
        const TTypeAnnotationNode* inputItemType = Aggregate.GetInput()->GetIUType(aggregationTraits.Input, Ctx);
        const TTypeAnnotationNode* outputItemType = Aggregate.GetIUType(output, Ctx);
        Y_ENSURE(inputItemType && outputItemType, "Cannot find type for item");
        aggColumns[originalColName].push_back(
            std::make_tuple(aggregationTraits.AggFunction, resultColName, inputItemType, outputItemType, aggregationTraits.Unwrap));
    }

    THashMap<TString, TString> aggFieldsMap;
    THashSet<TString> keyColNames;
    keyColNames.insert(keyFields.begin(), keyFields.end());
    for (ui32 i = 0; i < inputColumns.size(); ++i) {
        const auto& originalColName = inputColumns[i];
        if (auto it = aggColumns.find(originalColName); it != aggColumns.end()) {
            const auto& aggFields = it->second;
            for (ui32 j = 0; j < aggFields.size(); ++j) {
                const auto& tupleTraits = aggFields[j];
                const auto& aggFunction = std::get<0>(tupleTraits);
                const auto& resultColName = std::get<1>(tupleTraits);
                const auto* inputType = std::get<2>(tupleTraits);
                const auto* outputType = std::get<3>(tupleTraits);
                const auto unwrap = std::get<4>(tupleTraits);
                const auto stateName = Names.GetTemporaryName("__kqp_agg_state_" + aggFunction + "_" + originalColName + "_" + ToString(j) + "_");

                TString inputField;
                if (!aggFieldsMap.contains(originalColName)) {
                    inputField = Names.GetTemporaryName("__kqp_agg_input_col_" + originalColName + "_" + ToString(j) + "_");
                    inputFields.push_back(inputField);
                    aggFieldsMap[originalColName] = inputField;
                } else {
                    inputField = aggFieldsMap[originalColName];
                }

                TPhysicalAggregationTraits phyTraits(inputField, stateName, originalColName, resultColName, aggFunction, inputType, outputType, unwrap);
                if (inputColumnsToAggFunction.contains(originalColName)) {
                    phyTraits.InputAggFunc = inputColumnsToAggFunction[originalColName];
                }
                phyAggTraitsList.emplace_back(std::move(phyTraits));
                // Map agg state name to result name.
                renameMap[stateName] = resultColName;
            }
        } else {
            TString inputField = originalColName;
            if (keyColNames.contains(originalColName)) {
                inputField = Names.GetTemporaryName("__kqp_agg_input_key_" + originalColName + "_"  + ToString(i) + "_");
            }
            keyColNames.insert(inputField);
            inputFields.push_back(inputField);
        }
    }
}

TVector<TString> TPhysicalAggregationBuilder::GetKeyFields() const {
    const auto& keyColumns = Aggregate.GetKeyColumns();
    TVector<TString> keyFields;
    TUnorderedIUs emitted;
    for (const auto keyColumn : keyColumns.Items()) {
        // Preserve key order while collapsing aliases rebound to the same ID.
        if (emitted.Add(keyColumn)) {
            keyFields.push_back(Names.Get(keyColumn));
        }
    }
    return keyFields;
}

TExprNode::TPtr TPhysicalAggregationBuilder::CreateNothingForEmptyInput(const TVector<TPhysicalAggregationTraits>& phyTraitsList) {
    TVector<const TItemExprType*> outputItems;
    for (const auto& traits : phyTraitsList) {
        outputItems.push_back(Ctx.MakeType<TItemExprType>(traits.ResultColName, traits.OutputItemType));
    }
    const auto* aggStructType = Ctx.MakeType<TStructExprType>(outputItems);
    auto newAggStructType = aggStructType;

    bool processTuple = false;
    if (Aggregate.GetAggregationPhase() == EOpPhase::Final) {
        for (const auto& item : aggStructType->GetItems()) {
            auto itemType = item->Cast<TItemExprType>();
            auto originalFieldType = itemType->GetItemType();
            if (auto fieldType = &RemoveOptionality(*originalFieldType); fieldType->GetKind() == ETypeAnnotationKind::Tuple) {
                processTuple = true;
                break;
            }
        }
    }

    if (processTuple) {
        THashMap<TString, const TTypeAnnotationNode*> colTypeMap;
        colTypeMap = GetIntermediateAggregationInputType();

        TVector<const TItemExprType*> newItems;
        for (const auto& traits : phyTraitsList) {
            const auto inputType = traits.InputItemType;
            const auto outputType = traits.OutputItemType;
            const auto& originalColName = traits.OriginalColName;
            const auto& resultColName = traits.ResultColName;
            if (auto fieldType = &RemoveOptionality(*inputType); fieldType->GetKind() == ETypeAnnotationKind::Tuple) {
                auto tupleType = fieldType->Cast<TTupleExprType>()->GetItems();
                Y_ENSURE(tupleType.size() == 2);
                auto newFieldType = tupleType.front();
                if (IsDecimalType(newFieldType)) {
                    const auto it = colTypeMap.find(originalColName);
                    Y_ENSURE(it != colTypeMap.end(), TStringBuilder() << "Cannot find a col name: " << originalColName;);
                    newFieldType = it->second;
                }
                if (inputType->IsOptionalOrNull()) {
                    newFieldType = Ctx.MakeType<TOptionalExprType>(newFieldType);
                }
                newItems.emplace_back(Ctx.MakeType<TItemExprType>(resultColName, newFieldType));
            } else {
                newItems.emplace_back(Ctx.MakeType<TItemExprType>(resultColName, outputType));
            }
        }

        newAggStructType = Ctx.MakeType<TStructExprType>(newItems);
    }

    // clang-format off
    return Build<TCoNothing>(Ctx, Pos)
        .OptionalType<TCoOptionalType>()
            .ItemType(ExpandType(Pos, *newAggStructType, Ctx))
        .Build()
    .Done().Ptr();
    // clang-format on
}

bool TPhysicalAggregationBuilder::NeedToWrapWithCoalesce(const TPhysicalAggregationTraits& traits, EOpPhase aggregationPhase) const {
    // count -> intermediate::count() + final::sum()
    const auto& aggFunc = traits.AggFunc;
    auto maybeInputAggFunc = traits.InputAggFunc;
    return aggFunc == "count" || (aggregationPhase == EOpPhase::Final && aggFunc == "sum" && maybeInputAggFunc.has_value() && *maybeInputAggFunc == "count") ||
           traits.Unwrap;
}

TExprNode::TPtr TPhysicalAggregationBuilder::MapCondenseOutput(TExprNode::TPtr input, const TVector<TPhysicalAggregationTraits>& traitsList,
                                                               const THashMap<TString, TString>& renameMap, EOpPhase aggregationPhase) {
    // clang-format off
     return Ctx.Builder(Pos)
        .Callable("Map")
            .Add(0, input)
            .Lambda(1)
                .Param("arg")
                .Callable(0, "AsStruct")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    for (ui32 i = 0; i < traitsList.size(); ++i) {
                        // Apply rename.
                        auto fieldName = traitsList[i].StateFieldName;
                        auto it = renameMap.find(fieldName);
                        if (it != renameMap.end()) {
                            fieldName = it->second;
                        }

                        if (NeedToWrapWithCoalesce(traitsList[i], aggregationPhase)) {
                            parent.List(i)
                                .Atom(0, fieldName)
                                .Callable(1, "Coalesce")
                                    .Callable(0, "Member")
                                        .Arg(0, "arg")
                                        .Atom(1, fieldName)
                                    .Seal()
                                    .Callable(1, "Uint64")
                                        .Atom(0, "0")
                                    .Seal()
                                .Seal()
                            .Seal();
                        } else {
                            parent.List(i)
                                .Atom(0, fieldName)
                                .Callable(1, "Member")
                                    .Arg(0, "arg")
                                    .Atom(1, fieldName)
                                .Seal()
                            .Seal();
                        }
                    }
                    return parent;
                })
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildCondenseForAggregationOutputWithEmptyKeys(TExprNode::TPtr input,
                                                                                            const TVector<TPhysicalAggregationTraits>& traitsList,
                                                                                            const THashMap<TString, TString>& renameMap,
                                                                                            EOpPhase aggregationPhase) {
    // clang-format off
    input = Build<TCoCondense>(Ctx, Pos)
        .Input(input)
        .State(CreateNothingForEmptyInput(traitsList))
        .SwitchHandler()
            .Args({"item", "state"})
            .Body(MakeBool<false>(Pos, Ctx))
        .Build()
        .UpdateHandler()
            .Args({"item", "state"})
            .Body<TCoJust>()
                .Input("item")
            .Build()
        .Build()
    .Done().Ptr();
    // clang-format on

    return MapCondenseOutput(input, traitsList, renameMap, aggregationPhase);
}

THashMap<TString, const TTypeAnnotationNode*> TPhysicalAggregationBuilder::GetIntermediateAggregationInputType() const {
    THashMap<TString, const TTypeAnnotationNode*> colTypeMap;
    if (Aggregate.GetInput()->GetKind() != EOperator::UnionAll) {
        return colTypeMap;
    }

    // DISTINCT expansion supplies one real partial state per output and NULL
    // padding in the other branches. Follow that correspondence, not names.
    const auto& unionAll = CastOperator<TOpUnionAll>(*Aggregate.GetInput());
    for (const auto& [output, row] : unionAll.GetColumns().Items()) {
        for (ui32 child = 0; child < row.Inputs.size(); ++child) {
            auto id = row.Inputs[child];
            auto* branch = unionAll.GetChildren()[child];
            if (branch->GetKind() == EOperator::Map) {
                auto& map = CastOperator<TOpMap>(*branch);
                if (const auto* element = map.FindOutputElement(id)) {
                    const auto& expression = element->GetExpression();
                    auto value = expression.GetExpressionBody();
                    if (value->IsCallable("Just")) {
                        value = value->HeadPtr();
                    }
                    if (!value->IsCallable("Member") || &value->Head() != &expression.Node->Head().Head()) {
                        continue; // NULL padding, not a partial-state binding.
                    }
                    id = GetMemberId(*value);
                }
                branch = map.GetInput().Get();
            }
            if (branch->GetKind() != EOperator::Aggregate) {
                return {};
            }
            const auto& partial = CastOperator<TOpAggregate>(*branch);
            if (const auto* traits = partial.GetAggregationTraits().Find(id)) {
                const auto* type = partial.GetInput()->GetIUType(traits->Input, Ctx);
                colTypeMap.emplace(Names.Get(output), &RemoveOptionality(*type));
                break;
            }
        }
    }
    return colTypeMap;
}

TExprNode::TPtr TPhysicalAggregationBuilder::BuildNativeMetadata(const TVector<TString>& keyFields, const TVector<TString>& inputFields,
    const TVector<TPhysicalAggregationTraits>& traits, const TExprNode& finish) {
    using namespace NKikimr::NMiniKQL;
    if (!NativeVersion) {
        return {};
    }
    if (NativeVersion != DqNativeAggregationVersion) {
        YQL_CLOG(TRACE, CoreDq) << "[NEW RBO Physical aggregation] Unsupported DqHashAggregationDescriptorVersion "
            << NativeVersion << " (supported version " << DqNativeAggregationVersion << "), skipping native descriptors";
        return {};
    }
    TDqNativeAggregationParams native;
    native.Version = NativeVersion;
    ui32 state = 0;
    for (const auto& trait : traits) {
        if (trait.AggFunc == "distinct") {
            continue;
        }
        const ui32 stateIndex = state++;
        if (trait.AggFunc != "sum" && trait.AggFunc != "count" && trait.AggFunc != "min" &&
            trait.AggFunc != "max" && trait.AggFunc != "some" && trait.AggFunc != "avg") {
            continue;
        }
        const auto* type = trait.InputItemType;
        const bool optional = type->GetKind() == ETypeAnnotationKind::Optional;
        if (optional) {
            type = type->Cast<TOptionalExprType>()->GetItemType();
        }
        bool supported = false;
        bool merge = trait.AggFunc == "avg" && Aggregate.GetAggregationPhase() == EOpPhase::Final;
        if (type->GetKind() == ETypeAnnotationKind::Data) {
            switch (type->Cast<TDataExprType>()->GetSlot()) {
                case NUdf::EDataSlot::Int8: case NUdf::EDataSlot::Int16: case NUdf::EDataSlot::Int32: case NUdf::EDataSlot::Int64:
                case NUdf::EDataSlot::Uint8: case NUdf::EDataSlot::Uint16: case NUdf::EDataSlot::Uint32: case NUdf::EDataSlot::Uint64:
                case NUdf::EDataSlot::Decimal:
                    supported = true;
                    break;
                case NUdf::EDataSlot::Float: case NUdf::EDataSlot::Double:
                    supported = trait.AggFunc != "sum";
                    break;
                default:
                    break;
            }
        } else if (trait.AggFunc == "avg" && type->GetKind() == ETypeAnnotationKind::Tuple) {
            const auto& items = type->Cast<TTupleExprType>()->GetItems();
            merge = items.size() == 2 && items[0]->GetKind() == ETypeAnnotationKind::Data &&
                items[1]->GetKind() == ETypeAnnotationKind::Data &&
                (items[0]->Cast<TDataExprType>()->GetSlot() == EDataSlot::Double || items[0]->Cast<TDataExprType>()->GetSlot() == EDataSlot::Decimal) &&
                items[1]->Cast<TDataExprType>()->GetSlot() == EDataSlot::Uint64;
            supported = merge;
        } else {
            supported = trait.AggFunc == "count" && type->GetKind() == ETypeAnnotationKind::Void && !optional;
        }
        if (!supported) {
            continue;
        }
        TDqNativeAggregationDescriptor descriptor;
        descriptor.Aggregation = trait.AggFunc == "count" ? (optional ? "count_present" : "count_rows") :
            merge ? "avg_merge" : trait.AggFunc;
        descriptor.Finalizer = "identity";
        descriptor.States = {stateIndex};
        if (descriptor.Aggregation != "count_rows") {
            const auto it = std::find(inputFields.begin(), inputFields.end(), trait.AggFieldName);
            Y_ENSURE(it != inputFields.end());
            descriptor.Inputs = {ui32(it - inputFields.begin())};
        }
        const auto* stateArg = finish.Head().Child(keyFields.size() + stateIndex);
        const bool stateOptional = optional && trait.AggFunc != "count";
        for (ui32 i = 1; i < finish.ChildrenSize(); ++i) {
            auto finalizer = NYql::NDq::MatchNativeAggregationFinalizer(*finish.Child(i), *stateArg, trait.AggFunc == "avg", stateOptional);
            if (!finalizer.empty()) {
                descriptor.Finalizer = std::move(finalizer);
                descriptor.Outputs.push_back(i - 1);
            }
        }
        if (descriptor.Outputs.size() <= 1) {
            native.Descriptors.push_back(std::move(descriptor));
        }
    }
    return native.Descriptors.empty() ? TExprNode::TPtr{} : NYql::NDq::BuildNativeAggregationMetadata(native, Pos, Ctx);
}

NPhysicalConvertionUtils::TStageBody TPhysicalAggregationBuilder::BuildPhysicalOp(const NPhysicalConvertionUtils::TStageBody& input, std::optional<i64> memLimit) {

    Y_ENSURE(Aggregate.IsDistinctAll() || !Aggregate.GetKeyColumns().Items().empty()
        || !Aggregate.GetAggregationTraits().Keys().Empty(),
        "Scalar aggregation without aggregation traits is not supported");
    // We get input columns based on key columns and aggregation traits.
    const TVector<TString> inputColumns = GetInputColumns();
    // Just a full names of key columns.
    const TVector<TString> keyFields = GetKeyFields();
    const bool isDistinct = Aggregate.IsDistinctAll();
    const auto aggregationPhase = Aggregate.GetAggregationPhase();
    TExprNode::TPtr memoryLimit =
        (memLimit.has_value() && aggregationPhase == EOpPhase::Intermediate) ? Ctx.NewAtom(Pos, ToString(*memLimit)) : Ctx.NewAtom(Pos, "");


    // The difference from the input column is that the agg columns are renamed to columns that do not have the same names for the key column and the input
    // columns.
    TVector<TString> inputFields;
    TVector<TPhysicalAggregationTraits> phyAggregationTraitsList;
    THashMap<TString, TString> renameMap;
    // Here we want to create a internal physical aggregation traits.
    BuildPhysicalAggregationTraits(inputColumns, keyFields, inputFields, phyAggregationTraitsList, renameMap);

    // The combiner works on a wide flow, so take the body wide directly: narrowing here only
    // to re-expand would emit a ToFlow/ExpandMap pair for peephole to fold back out again.
    auto wideInput = input.AsWide(inputColumns, Ctx, Names);

    // clang-format off
    if (UseBlocks) {
        wideInput = Build<TCoWideToBlocks>(Ctx, Pos)
            .Input<TCoFromFlow>()
                .Input(wideInput)
            .Build()
        .Done().Ptr();
    }

    auto wideCombiner = Ctx.Builder(Pos)
        .Callable(PhysicalAggregationName)
            .Add(0, wideInput)
            .Add(1, memoryLimit)
            .Add(2, BuildKeyExtractorLambda(keyFields, inputColumns))
            .Add(3, BuildInitHandlerLambda(keyFields, inputFields, phyAggregationTraitsList))
            .Add(4, BuildUpdateHandlerLambda(keyFields, inputFields, phyAggregationTraitsList, isDistinct))
            .Add(5, BuildFinishHandlerLambda(keyFields, phyAggregationTraitsList, isDistinct))
        .Seal()
    .Build();
    // clang-format on

    if (auto metadata = BuildNativeMetadata(keyFields, inputFields, phyAggregationTraitsList, *wideCombiner->Child(5))) {
        auto children = wideCombiner->ChildrenList();
        children.push_back(Ctx.NewList(Pos, {}));
        children.push_back(std::move(metadata));
        wideCombiner = Ctx.ChangeChildren(*wideCombiner, std::move(children));
    }

    if (UseBlocks) {
        wideCombiner = Build<TCoToFlow>(Ctx, Pos)
            .Input<TCoWideFromBlocks>()
                .Input(wideCombiner)
            .Build()
        .Done().Ptr();
    }

    // Scalar aggregation over a possibly empty input needs the struct-based Condense machinery
    // to emit its default row, so that case keeps the narrow path. Everything else - grouped
    // aggregation in any phase, and scalar aggregation in the intermediate phase - can hand the
    // combiner's wide output straight to the next operator.
    const bool needsCondense = IsScalarAggregation() && aggregationPhase != EOpPhase::Intermediate;
    if (!needsCondense) {
        // The combiner layout is the one BuildNarrowMapForPhysicalAggregationOutput names.
        TVector<TString> outputFields;
        if (!isDistinct) {
            outputFields = keyFields;
        }
        for (const auto& aggTraits : phyAggregationTraitsList) {
            outputFields.push_back(aggTraits.StateFieldName);
        }
        Y_ENSURE(outputFields.size() == Aggregate.GetOutputIUs().Size());

        const auto liveOutputs = NPhysicalConvertionUtils::BuildNameSet(
            NPhysicalConvertionUtils::GetLiveOutputIUs(Aggregate), Names);

        TVector<TString> allColumns;
        TVector<TString> keptColumns;
        allColumns.reserve(outputFields.size());
        for (const auto& field : outputFields) {
            auto name = field;
            if (const auto it = renameMap.find(name); it != renameMap.end()) {
                name = it->second;
            }
            if (liveOutputs.contains(name)) {
                keptColumns.push_back(name);
            }
            allColumns.push_back(std::move(name));
        }

        YQL_CLOG(TRACE, CoreDq) << "[NEW RBO Physical aggregation] " << KqpExprToPrettyString(TExprBase(wideCombiner), Ctx);
        // With PruneUnusedOutputs the combiner already emits only the live columns.
        if (PruneUnusedOutputs) {
            return NPhysicalConvertionUtils::TStageBody::Wide(wideCombiner, std::move(keptColumns));
        }
        return NPhysicalConvertionUtils::BuildLiveWideBody(wideCombiner, allColumns, liveOutputs, Ctx);
    }

    auto physicalAggregation =
        BuildNarrowMapForPhysicalAggregationOutput(wideCombiner, keyFields, phyAggregationTraitsList, renameMap, isDistinct, aggregationPhase);
    physicalAggregation =
        BuildCondenseForAggregationOutputWithEmptyKeys(physicalAggregation, phyAggregationTraitsList, renameMap, aggregationPhase);

    YQL_CLOG(TRACE, CoreDq) << "[NEW RBO Physical aggregation] " << KqpExprToPrettyString(TExprBase(physicalAggregation), Ctx);
    // clang-format off
    return NPhysicalConvertionUtils::TStageBody::Narrow(Ctx.Builder(Pos)
        .Callable("FromFlow")
            .Add(0, physicalAggregation)
        .Seal()
    .Build());
    // clang-format on
}

bool TPhysicalAggregationBuilder::IsDecimalType(const TTypeAnnotationNode* typeNode) const {
    auto type = &RemoveOptionality(*typeNode);
    if (type->GetKind() == ETypeAnnotationKind::Tuple) {
        auto items = type->Cast<TTupleExprType>()->GetItems();
        Y_ENSURE(items.size() == 2);
        type = items.front();
    }
    const auto features = NUdf::GetDataTypeInfo(type->Cast<TDataExprType>()->GetSlot()).Features;
    bool isdecimal = (features & NUdf::EDataTypeFeatures::DecimalType);
    return isdecimal;
}

TPhysicalAggregationBuilder::TDecimalType TPhysicalAggregationBuilder::GetDecimalType(const TTypeAnnotationNode* typeNode) const {
    auto itemType = typeNode;
    if (itemType->IsOptionalOrNull()) {
        itemType = itemType->Cast<TOptionalExprType>()->GetItemType();
    }

    if (itemType->GetKind() == ETypeAnnotationKind::Tuple) {
        itemType = itemType->Cast<TTupleExprType>()->GetItems().front();
    }

    auto dataExprParams = dynamic_cast<const TDataExprParamsType*>(itemType);
    Y_ENSURE(dataExprParams);
    return TDecimalType(TString(dataExprParams->GetParamOne()), TString(dataExprParams->GetParamTwo()));
}

bool TPhysicalAggregationBuilder::IsScalarAggregation() const {
    return Aggregate.GetKeyColumns().Items().empty();
}
