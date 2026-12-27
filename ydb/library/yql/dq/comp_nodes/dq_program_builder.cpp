#include "dq_program_builder.h"
#include "type_utils.h"

#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_cast.h>

namespace NKikimr {
namespace NMiniKQL {

namespace {

TRuntimeNode SerializeNativeAggregations(TDqProgramBuilder& pb, const TDqNativeAggregationParams& native) {
    TRuntimeNode::TList descriptors;
    for (const auto& descriptor : native.Descriptors) {
        descriptors.push_back(pb.NewTuple({
            pb.NewDataLiteral<NUdf::EDataSlot::String>(descriptor.Aggregation),
            pb.NewDataLiteral<NUdf::EDataSlot::String>(descriptor.Finalizer),
            pb.AsTuple(descriptor.Inputs), pb.AsTuple(descriptor.Outputs), pb.AsTuple(descriptor.States)}));
    }
    return pb.NewTuple(descriptors);
}

void ValidateNativeParams(const TDqNativeAggregationParams& native) {
    MKQL_ENSURE(native.Version <= DqNativeAggregationVersion, "Unsupported native aggregation version");
    MKQL_ENSURE(bool(native.Version) == !native.Descriptors.empty(), "Native version and descriptors must be enabled together");
}

void ValidateHashJoinKeyColumns(EJoinKind joinKind, const TArrayRef<const ui32>& leftKeyColumns,
                                const TArrayRef<const ui32>& rightKeyColumns) {
    MKQL_ENSURE(leftKeyColumns.size() == rightKeyColumns.size(), "Key column count mismatch");
    if (joinKind == EJoinKind::Cross) {
        MKQL_ENSURE(leftKeyColumns.empty(), "Specifying key columns is not allowed for cross join");
    }
}

} // namespace

TDqProgramBuilder::TDqProgramBuilder(const TTypeEnvironment& env, const IFunctionRegistry& functionRegistry)
    : TProgramBuilder(env, functionRegistry)
{}

TCallableBuilder TDqProgramBuilder::BuildCommonCombinerParams(
    const TStringBuf operatorName, const TRuntimeNode operatorParams, const TRuntimeNode flowOrStream,
    const TProgramBuilder::TWideLambda& keyExtractor, const TProgramBuilder::TBinaryWideLambda& init,
    const TProgramBuilder::TTernaryWideLambda& update, const TProgramBuilder::TBinaryWideLambda& finish)
{
    const auto wideComponents = GetWideComponents(flowOrStream.GetStaticType());
    const bool isFlow = flowOrStream.GetStaticType()->IsFlow();

    std::vector<TType*> unblockedWideComponents;
    bool hasBlocks = UnwrapBlockTypes(wideComponents, unblockedWideComponents);
    if (hasBlocks) {
        unblockedWideComponents.pop_back(); // Block height parameter
    }

    TRuntimeNode::TList itemArgs;
    itemArgs.reserve(unblockedWideComponents.size());

    auto i = 0U;
    std::generate_n(std::back_inserter(itemArgs), unblockedWideComponents.size(),
                    [&]() { return Arg(unblockedWideComponents[i++]); });

    const auto keys = keyExtractor(itemArgs);

    TRuntimeNode::TList keyArgs;
    keyArgs.reserve(keys.size());
    std::transform(keys.cbegin(), keys.cend(), std::back_inserter(keyArgs),
                   [&](TRuntimeNode key) { return Arg(key.GetStaticType()); });

    const auto first = init(keyArgs, itemArgs);

    TRuntimeNode::TList stateArgs;
    stateArgs.reserve(first.size());
    std::transform(first.cbegin(), first.cend(), std::back_inserter(stateArgs),
                   [&](TRuntimeNode state) { return Arg(state.GetStaticType()); });

    const auto next = update(keyArgs, itemArgs, stateArgs);
    MKQL_ENSURE(next.size() == first.size(), "Mismatch init and update state size.");

    TRuntimeNode::TList finishKeyArgs;
    finishKeyArgs.reserve(keys.size());
    std::transform(keys.cbegin(), keys.cend(), std::back_inserter(finishKeyArgs),
                   [&](TRuntimeNode key) { return Arg(key.GetStaticType()); });

    TRuntimeNode::TList finishStateArgs;
    finishStateArgs.reserve(next.size());
    std::transform(next.cbegin(), next.cend(), std::back_inserter(finishStateArgs),
                   [&](TRuntimeNode state) { return Arg(state.GetStaticType()); });

    const auto output = finish(finishKeyArgs, finishStateArgs);

    std::vector<TType*> outputWideComponents;
    outputWideComponents.reserve(output.size() + hasBlocks ? 1 : 0);
    std::transform(output.cbegin(), output.cend(), std::back_inserter(outputWideComponents),
                   std::bind(&TRuntimeNode::GetStaticType, std::placeholders::_1));
    if (hasBlocks) {
        WrapArrayBlockTypes(outputWideComponents, *this);
        auto blockSizeType = NewDataType(NUdf::TDataType<ui64>::Id);
        auto blockSizeBlockType = NewBlockType(blockSizeType, TBlockType::EShape::Scalar);
        outputWideComponents.push_back(blockSizeBlockType);
    }

    TType* const returnWideType = NewMultiType(outputWideComponents);
    TType* const returnType = isFlow ? NewFlowType(returnWideType) : NewStreamType(returnWideType);
    TCallableBuilder callableBuilder(GetTypeEnvironment(), operatorName, returnType);

    callableBuilder.Add(flowOrStream);
    callableBuilder.Add(operatorParams);
    callableBuilder.Add(NewTuple(keyArgs));
    callableBuilder.Add(NewTuple(stateArgs));
    callableBuilder.Add(NewTuple(itemArgs));
    callableBuilder.Add(NewTuple(keys));
    callableBuilder.Add(NewTuple(first));
    callableBuilder.Add(NewTuple(next));
    callableBuilder.Add(NewTuple(finishKeyArgs));
    callableBuilder.Add(NewTuple(finishStateArgs));
    callableBuilder.Add(NewTuple(output));

    return callableBuilder;
}

TRuntimeNode TDqProgramBuilder::DqHashCombine(TRuntimeNode flow, ui64 memLimit, const TWideLambda& keyExtractor,
                                              const TBinaryWideLambda& init, const TTernaryWideLambda& update,
                                              const TBinaryWideLambda& finish, const TDqNativeAggregationParams& native)
{
    ValidateNativeParams(native);
    TRuntimeNode::TList operatorParamsList;
    operatorParamsList.push_back(NewDataLiteral<ui64>(memLimit));
    if (native.Version) {
        operatorParamsList.push_back(NewDataLiteral<ui32>(native.Version));
    }
    TRuntimeNode operatorParams = NewTuple(operatorParamsList);

    TCallableBuilder callableBuilder =
        BuildCommonCombinerParams("DqHashCombine"sv, operatorParams, flow, keyExtractor, init, update, finish);

    if (native.Version) {
        callableBuilder.Add(SerializeNativeAggregations(*this, native));
    }
    return TRuntimeNode(callableBuilder.Build(), false);
}

TRuntimeNode TDqProgramBuilder::DqHashAggregate(TRuntimeNode flow, const bool spilling, const TWideLambda& keyExtractor,
                                                const TBinaryWideLambda& init, const TTernaryWideLambda& update,
                                                const TBinaryWideLambda& finish, const TDqNativeAggregationParams& native)
{
    ValidateNativeParams(native);
    TRuntimeNode::TList operatorParamsList;
    operatorParamsList.push_back(NewDataLiteral<bool>(spilling));
    if (native.Version) {
        operatorParamsList.push_back(NewDataLiteral<ui32>(native.Version));
    }
    TRuntimeNode operatorParams = NewTuple(operatorParamsList);

    TCallableBuilder callableBuilder =
        BuildCommonCombinerParams("DqHashAggregate"sv, operatorParams, flow, keyExtractor, init, update, finish);

    if (native.Version) {
        callableBuilder.Add(SerializeNativeAggregations(*this, native));
    }
    return TRuntimeNode(callableBuilder.Build(), false);
}

TRuntimeNode TDqProgramBuilder::AsTuple(TArrayRef<const ui32> nums) {
    TRuntimeNode::TList tupleNodes;
    std::transform(nums.cbegin(), nums.cend(), std::back_inserter(tupleNodes), [this](const ui32 idx) {
        return NewDataLiteral(idx);
    });
    return NewTuple(tupleNodes);
}

TRuntimeNode::TList TDqProgramBuilder::MakeRowArgs(TRuntimeNode input, bool forceOptional) {
    std::vector<TType*> columns;
    if (UnwrapBlockTypes(GetWideComponents(input.GetStaticType()), columns)) {
        MKQL_ENSURE(!columns.empty(), "Expected a block length column in a block input");
        columns.pop_back();
    }

    TRuntimeNode::TList args;
    args.reserve(columns.size());
    for (TType* column : columns) {
        args.push_back(Arg(forceOptional && !column->IsOptional() && !column->IsNull() ? NewOptionalType(column) : column));
    }
    return args;
}

TRuntimeNode::TList TDqProgramBuilder::MakeBlockRowArgs(TRuntimeNode input, bool forceOptional) {
    std::vector<TType*> columns;
    MKQL_ENSURE(UnwrapBlockTypes(GetWideComponents(input.GetStaticType()), columns) && !columns.empty(),
                "Expected a block length column in a block input");
    columns.pop_back();

    TRuntimeNode::TList args;
    args.reserve(columns.size());
    for (TType* column : columns) {
        TType* itemType = forceOptional && !column->IsOptional() && !column->IsNull() ? NewOptionalType(column) : column;
        args.push_back(Arg(NewBlockType(itemType, TBlockType::EShape::Many)));
    }
    return args;
}

TRuntimeNode TDqProgramBuilder::MakeHashJoinSettings(const TBlockHashJoinSettings& settings) {
    TRuntimeNode::TList settingsNodes = {NewDataLiteral(static_cast<ui32>(settings.BuildSide))};
    const bool hasAny = settings.Any != EAnyJoinSettings::None;
    if (!settings.EqualNullsKeys.empty() || settings.Mark || hasAny) {
        settingsNodes.push_back(AsTuple(settings.EqualNullsKeys));
    }
    if (settings.Mark || hasAny) {
        settingsNodes.push_back(NewDataLiteral<bool>(settings.Mark));
        settingsNodes.push_back(AsTuple(settings.MarkKeys));
    }
    if (hasAny) {
        settingsNodes.push_back(NewDataLiteral(static_cast<ui32>(settings.Any)));
    }
    return NewTuple(settingsNodes);
}

void TDqProgramBuilder::AddJoinFilters(TCallableBuilder& callableBuilder, TRuntimeNode leftInput,
                                       TRuntimeNode rightInput, EJoinKind joinKind,
                                       const TJoinFilterLambda& leftFilter, const TJoinFilterLambda& rightFilter,
                                       const TJoinCommonFilterLambda& commonFilter, bool blockFilters) {
    if (!leftFilter && !rightFilter && !commonFilter) {
        return;
    }

    TRuntimeNode::TList leftArgs;
    if (leftFilter || commonFilter) {
        leftArgs = blockFilters ? MakeBlockRowArgs(leftInput, ForceLeftOptional(joinKind))
                                : MakeRowArgs(leftInput, ForceLeftOptional(joinKind));
    }
    TRuntimeNode::TList rightArgs;
    if (rightFilter || commonFilter) {
        rightArgs = blockFilters ? MakeBlockRowArgs(rightInput, ForceRightOptional(joinKind))
                                 : MakeRowArgs(rightInput, ForceRightOptional(joinKind));
    }

    if (blockFilters) {
        TRuntimeNode blockLenArg = Arg(NewBlockType(NewDataType(NUdf::TDataType<ui64>::Id), TBlockType::EShape::Scalar));
        const auto asBlockPredicate = [this](TRuntimeNode body) {
            TType* type = body.GetStaticType();
            MKQL_ENSURE(type->IsBlock(),
                        "Block join filter must return a block or scalar type, got " << type->GetKindAsStr());
            TType* item = AS_TYPE(TBlockType, type)->GetItemType();
            if (item->IsOptional()) {
                item = AS_TYPE(TOptionalType, item)->GetItemType();
            }
            MKQL_ENSURE(item->IsData() && AS_TYPE(TDataType, item)->GetSchemeType() == NUdf::TDataType<bool>::Id,
                        "Block join filter must return Bool or Optional<Bool>, got " << type->GetKindAsStr());
            return NewTuple({body});
        };

        auto withLen = [&](const TRuntimeNode::TList& args) {
            TRuntimeNode::TList extended = args;
            extended.push_back(blockLenArg);
            return extended;
        };

        callableBuilder.Add(NewTuple(leftArgs));
        callableBuilder.Add(NewTuple(rightArgs));
        callableBuilder.Add(leftFilter ? asBlockPredicate(leftFilter(withLen(leftArgs))) : NewEmptyTuple());
        callableBuilder.Add(rightFilter ? asBlockPredicate(rightFilter(withLen(rightArgs))) : NewEmptyTuple());
        callableBuilder.Add(commonFilter ? asBlockPredicate(commonFilter(leftArgs, withLen(rightArgs))) : NewEmptyTuple());
        callableBuilder.Add(blockLenArg);
        return;
    }

    const auto asPredicate = [this](TRuntimeNode body) {
        TType* type = body.GetStaticType();
        TType* item = type->IsOptional() ? AS_TYPE(TOptionalType, type)->GetItemType() : type;
        MKQL_ENSURE(item->IsData() && AS_TYPE(TDataType, item)->GetSchemeType() == NUdf::TDataType<bool>::Id,
                    "Join filter must return Bool or Optional<Bool>, got " << type->GetKindAsStr());
        return NewTuple({body});
    };

    callableBuilder.Add(NewTuple(leftArgs));
    callableBuilder.Add(NewTuple(rightArgs));
    callableBuilder.Add(leftFilter ? asPredicate(leftFilter(leftArgs)) : NewEmptyTuple());
    callableBuilder.Add(rightFilter ? asPredicate(rightFilter(rightArgs)) : NewEmptyTuple());
    callableBuilder.Add(commonFilter ? asPredicate(commonFilter(leftArgs, rightArgs)) : NewEmptyTuple());
}

TRuntimeNode TDqProgramBuilder::DqBlockHashJoin(TRuntimeNode leftStream, TRuntimeNode rightStream, EJoinKind joinKind,
                                                const TArrayRef<const ui32>& leftKeyColumns,
                                                const TArrayRef<const ui32>& rightKeyColumns,
                                                const TArrayRef<const ui32>& leftRenames,
                                                const TArrayRef<const ui32>& rightRenames, TType* returnType,
                                                TBlockHashJoinSettings settings,
                                                const TJoinFilterLambda& leftFilter,
                                                const TJoinFilterLambda& rightFilter,
                                                const TJoinCommonFilterLambda& commonFilter, bool blockFilters) {

    ValidateHashJoinKeyColumns(joinKind, leftKeyColumns, rightKeyColumns);

    TCallableBuilder callableBuilder(Env, __func__, returnType);
    callableBuilder.Add(leftStream);
    callableBuilder.Add(rightStream);
    callableBuilder.Add(NewDataLiteral(static_cast<ui32>(joinKind)));
    callableBuilder.Add(AsTuple(leftKeyColumns));
    callableBuilder.Add(AsTuple(rightKeyColumns));
    callableBuilder.Add(AsTuple(leftRenames));
    callableBuilder.Add(AsTuple(rightRenames));
    callableBuilder.Add(MakeHashJoinSettings(settings));
    AddJoinFilters(callableBuilder, leftStream, rightStream, joinKind, leftFilter, rightFilter, commonFilter,
                   blockFilters);

    return TRuntimeNode(callableBuilder.Build(), false);
}

TRuntimeNode TDqProgramBuilder::DqScalarHashJoin(TRuntimeNode leftFlow, TRuntimeNode rightFlow, EJoinKind joinKind,
                                                 const TArrayRef<const ui32>& leftKeyColumns,
                                                 const TArrayRef<const ui32>& rightKeyColumns,
                                                 const TArrayRef<const ui32>& leftRenames,
                                                 const TArrayRef<const ui32>& rightRenames, TType* returnType,
                                                 TBlockHashJoinSettings settings,
                                                 const TJoinFilterLambda& leftFilter,
                                                 const TJoinFilterLambda& rightFilter,
                                                 const TJoinCommonFilterLambda& commonFilter) {

    ValidateHashJoinKeyColumns(joinKind, leftKeyColumns, rightKeyColumns);

    TCallableBuilder callableBuilder(Env, __func__, returnType);
    callableBuilder.Add(leftFlow);
    callableBuilder.Add(rightFlow);
    callableBuilder.Add(NewDataLiteral(static_cast<ui32>(joinKind)));
    callableBuilder.Add(AsTuple(leftKeyColumns));
    callableBuilder.Add(AsTuple(rightKeyColumns));
    callableBuilder.Add(AsTuple(leftRenames));
    callableBuilder.Add(AsTuple(rightRenames));
    callableBuilder.Add(MakeHashJoinSettings(settings));
    AddJoinFilters(callableBuilder, leftFlow, rightFlow, joinKind, leftFilter, rightFilter, commonFilter);

    return TRuntimeNode(callableBuilder.Build(), false);
}

TRuntimeNode TDqProgramBuilder::DqWatermarkGenerator(
    TRuntimeNode input,
    const TUnaryLambda& watermarkExtractor,
    const TUnaryLambda& partitionKeyExtractor,
    const TUnaryLambda& writeTimeExtractor,
    TConstArrayRef<std::pair<std::string, std::string>> watermarkSettings,
    TRuntimeNode partitionKeys
) {
    auto returnType = AS_TYPE(TStreamType, input);
    auto itemType = returnType->GetItemType();

    const auto itemArg = Arg(itemType);
    const auto watermark = watermarkExtractor(itemArg);
    const auto partitionKey = partitionKeyExtractor(itemArg);
    const auto writeTime = writeTimeExtractor(itemArg);

    TRuntimeNode::TList watermarkSettingItems;
    for (const auto& [name, value] : watermarkSettings) {
        watermarkSettingItems.push_back(NewDataLiteral<NUdf::EDataSlot::String>(name));
        watermarkSettingItems.push_back(NewDataLiteral<NUdf::EDataSlot::String>(value));
    }
    const auto watermarkSettingsNode = NewList(NewDataType(NUdf::EDataSlot::String), watermarkSettingItems);

    TCallableBuilder callableBuilder(Env_, __func__, returnType);
    callableBuilder.Add(input);
    callableBuilder.Add(itemArg);
    callableBuilder.Add(watermark);
    callableBuilder.Add(partitionKey);
    callableBuilder.Add(writeTime);
    callableBuilder.Add(watermarkSettingsNode);
    callableBuilder.Add(partitionKeys);

    return TRuntimeNode(callableBuilder.Build(), false);
}

TType* TDqProgramBuilder::LastScalarIndexBlock() {
    return NewBlockType(NewDataType(NUdf::TDataType<ui64>::Id), TBlockType::EShape::Scalar);
}

} // namespace NMiniKQL
} // namespace NKikimr
