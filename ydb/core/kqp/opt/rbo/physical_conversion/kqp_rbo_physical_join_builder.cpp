#include "kqp_rbo_physical_join_builder.h"
#include "kqp_rbo_physical_convertion_utils.h"
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <algorithm>

using namespace NYql::NNodes;
using namespace NKikimr;
using namespace NKikimr::NKqp;

namespace {

EHashJoinImplementation GetHashJoinColumnSupport(const TTypeAnnotationNode* type, bool allowResourcePayload = false) {
    // The scalar converter packs a resource directly, with at most one optional layer.
    bool optional = false;
    while (true) {
        if (type->GetKind() == ETypeAnnotationKind::Tagged) {
            type = type->Cast<TTaggedExprType>()->GetBaseType();
        } else if (type->GetKind() == ETypeAnnotationKind::Optional) {
            allowResourcePayload = allowResourcePayload && !optional;
            optional = true;
            type = type->Cast<TOptionalExprType>()->GetItemType();
        } else {
            break;
        }
    }

    using enum EHashJoinImplementation;
    switch (type->GetKind()) {
        case ETypeAnnotationKind::List:
            return std::min(Scalar, GetHashJoinColumnSupport(type->Cast<TListExprType>()->GetItemType()));
        case ETypeAnnotationKind::Dict: {
            const auto* dict = type->Cast<TDictExprType>();
            return std::min({Scalar, GetHashJoinColumnSupport(dict->GetKeyType()), GetHashJoinColumnSupport(dict->GetPayloadType())});
        }
        case ETypeAnnotationKind::Variant:
            return std::min(Scalar, GetHashJoinColumnSupport(type->Cast<TVariantExprType>()->GetUnderlyingType()));
        case ETypeAnnotationKind::Tuple: {
            auto support = Block;
            for (const auto* item : type->Cast<TTupleExprType>()->GetItems()) {
                support = std::min(support, GetHashJoinColumnSupport(item));
            }
            return support;
        }
        case ETypeAnnotationKind::Struct: {
            auto support = Block;
            for (const auto* item : type->Cast<TStructExprType>()->GetItems()) {
                support = std::min(support, GetHashJoinColumnSupport(item->GetItemType()));
            }
            return support;
        }
        case ETypeAnnotationKind::Data:
        case ETypeAnnotationKind::Void:
        case ETypeAnnotationKind::Null:
        case ETypeAnnotationKind::EmptyList:
        case ETypeAnnotationKind::EmptyDict:
            return Block;
        case ETypeAnnotationKind::Resource:
            return allowResourcePayload ? Scalar : None;
        default:
            return None;
    }
}

bool BadKeyTypeForHashJoin(const TTypeAnnotationNode* type) {
    while (type && (type->GetKind() == ETypeAnnotationKind::Tagged || type->GetKind() == ETypeAnnotationKind::Optional)) {
        if (type->GetKind() == ETypeAnnotationKind::Tagged) {
            type = type->Cast<TTaggedExprType>()->GetBaseType();
        } else {
            type = type->Cast<TOptionalExprType>()->GetItemType();
        }
    }

    Y_ENSURE(type, "Null type for join key");

    switch (type->GetKind()) {
        case ETypeAnnotationKind::List:
        case ETypeAnnotationKind::Dict:
        case ETypeAnnotationKind::Variant:
        case ETypeAnnotationKind::Resource:
            return true;
        case ETypeAnnotationKind::Struct:
            for (const auto* item : type->Cast<TStructExprType>()->GetItems()) {
                if (BadKeyTypeForHashJoin(item->GetItemType())) {
                    return true;
                }
            }
            return false;
        case ETypeAnnotationKind::Tuple:
            for (const auto* element : type->Cast<TTupleExprType>()->GetItems()) {
                if (BadKeyTypeForHashJoin(element)) {
                    return true;
                }
            }
            return false;
        default:
            return false;
    }
}

bool BadTypesForBlockJoin(TOpJoin& join, TExprContext& ctx) {
    for (const auto & joinIU : join.GetAllKeys()) {
        if (BadKeyTypeForHashJoin(join.GetLeftInput()->GetIUType(joinIU.first, ctx))) {
            return true;
        }
        if (BadKeyTypeForHashJoin(join.GetRightInput()->GetIUType(joinIU.second, ctx))) {
            return true;
        }
    }
    return false;
}

EHashJoinImplementation GetHashJoinInputSupport(const IOperator& input, const TUnorderedIUs& columns,
    const TUnorderedIUs& keys, TExprContext& ctx) {
    auto support = EHashJoinImplementation::Block;
    for (const auto column : columns) {
        const auto* type = input.GetIUType(column, ctx);
        Y_ENSURE(type, "Missing hash join input column type");
        support = std::min(support, GetHashJoinColumnSupport(type, !keys.Contains(column)));
    }
    return support;
}

}

void NKikimr::NKqp::ResolveHashJoinImplementation(TOpJoin& join, bool enableScalarHashJoinFallback, TExprContext& ctx) {
    auto& implementation = join.Props.HashJoinImplementation;
    if (implementation != EHashJoinImplementation::Block) {
        return;
    }

    const auto joinAlgo = join.Props.JoinAlgo;
    const bool usesGraceFallback = joinAlgo == EJoinAlgoType::GraceJoin || joinAlgo == EJoinAlgoType::ReverseBlockJoin;
    if (!enableScalarHashJoinFallback || !usesGraceFallback || join.IsMarkJoin() || join.JoinKeys.Items().empty()) {
        if (BadTypesForBlockJoin(join, ctx)) {
            Y_ENSURE(!join.IsMarkJoin(), "Unsupported key types for a mark join");
            implementation = EHashJoinImplementation::None;
        }
        return;
    }

    implementation = std::min(
        GetHashJoinInputSupport(*join.GetLeftInput(), GetLiveIn(&join, 0), join.JoinKeys.Left(), ctx),
        GetHashJoinInputSupport(*join.GetRightInput(), GetLiveIn(&join, 1), join.JoinKeys.Right(), ctx));
}

TExprNode::TPtr TPhysicalJoinBuilder::BuildCrossJoin(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput) {
    TCoArgument leftArg{Ctx.NewArgument(Pos, "_kqp_left")};
    TCoArgument rightArg{Ctx.NewArgument(Pos, "_kqp_right")};
    const auto leftIUs = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 0);
    const auto rightIUs = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 1);

    leftInput = NPhysicalConvertionUtils::ExtractMembers(leftInput, Ctx, leftIUs, Names);
    rightInput = NPhysicalConvertionUtils::ExtractMembers(rightInput, Ctx, rightIUs, Names);

    TVector<TExprNode::TPtr> keys;
    for (const auto& iu : leftIUs) {
        YQL_CLOG(TRACE, CoreDq) << "Converting Cross Join, left key: " << Names.Get(iu);

        // clang-format off
        auto keyPtr = Build<TCoNameValueTuple>(Ctx, Pos)
            .Name().Build(Names.Get(iu))
            .Value<TCoMember>()
                .Struct(leftArg)
                .Name().Build(Names.Get(iu))
            .Build()
            .Done().Ptr();
        // clang-format on
        keys.push_back(keyPtr);
    }

    for (const auto& iu : rightIUs) {
        YQL_CLOG(TRACE, CoreDq) << "Converting Cross Join, right key: " << Names.Get(iu);

        // clang-format off
        auto keyPtr = Build<TCoNameValueTuple>(Ctx, Pos)
            .Name().Build(Names.Get(iu))
            .Value<TCoMember>()
                .Struct(rightArg)
                .Name().Build(Names.Get(iu))
            .Build()
            .Done().Ptr();
        // clang-format on
        keys.push_back(keyPtr);
    }

    // clang-format off
    // We have to `Condense` right input as single-element stream of lists (single list of all elements from the right),
    // because stream supports single iteration only
    //auto itemArg = Build<TCoArgument>(Ctx, Pos).Name("item").Done();
    auto rightAsStreamOfLists = Build<TCoCondense1>(Ctx, Pos)
        .Input<TCoToFlow>()
            .Input(rightInput)
            .Build()
        .InitHandler()
            .Args({"itemArg"})
            .Body<TCoAsList>()
                .Add("itemArg")
                .Build()
            .Build()
        .SwitchHandler()
            .Args({"item", "state"})
            .Body<TCoBool>()
                .Literal().Build("false")
                .Build()
            .Build()
        .UpdateHandler()
            .Args({"item", "state"})
            .Body<TCoAppend>()
                .List("state")
                .Item("item")
            .Build()
        .Build()
    .Done();

    auto flatMap = Build<TCoFlatMap>(Ctx, Pos)
        .Input(rightAsStreamOfLists)
        .Lambda()
            .Args({"rightAsList"})
            .Body<TCoFlatMap>()
                .Input(leftInput)
                .Lambda()
                    .Args({leftArg})
                    .Body<TCoMap>()
                        // here we have `List`, so we can iterate over it many times (for every `leftArg`)
                        .Input("rightAsList")
                        .Lambda()
                            .Args({rightArg})
                            .Body<TCoAsStruct>()
                                .Add(keys)
                            .Build()
                        .Build()
                    .Build()
                .Build()
            .Build()
        .Build()
    .Done().Ptr();

    return Build<TCoFromFlow>(Ctx, Pos)
        .Input(flatMap)
    .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr TPhysicalJoinBuilder::PrepareJoinSide(TExprNode::TPtr input, const TVector<TInfoUnitId>& colNames, TVector<TString>& joinKeys,
                                                      const TModifyKeysList& remap, const bool filterNulls) {
    // clang-format off
    auto castMap = Ctx.Builder(Pos)
        .Callable("Map")
            .Add(0, input)
            .Lambda(1)
                .Param("row")
                .Callable("AsStruct")
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                        ui32 i = 0U;
                        for (const auto& colName : colNames) {
                            const auto colNameStr = Names.Get(colName);
                            parent.List(i++)
                                .Atom(0, colNameStr)
                                .Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, colNameStr)
                                .Seal()
                            .Seal();
                        }
                        for (const auto& key : remap) {
                            parent.List(i++)
                                .Add(0, std::get<1>(key).Ptr())
                                .Callable(1, "StrictCast")
                                    .Callable(0, "Member")
                                        .Arg(0, "row")
                                        .Add(1, std::get<0>(key).Ptr())
                                    .Seal()
                                    .Add(1, ExpandType(Pos, *std::get<const TTypeAnnotationNode*>(key), Ctx))
                                .Seal()
                            .Seal();
                        }
                        return parent;
                    })
                .Seal()
            .Seal()
        .Seal()
    .Build();
    // clang-format on

    if (filterNulls) {
        TExprNode::TListType skipNullMembers, filterNullMembers;
        for (const auto& joinKey : joinKeys) {
            skipNullMembers.emplace_back(Ctx.NewAtom(Pos, joinKey));
        }

        for (const auto& remapTuple : remap) {
            auto key = std::get<1>(remapTuple).Ptr();
            if (std::get<const TTypeAnnotationNode*>(remapTuple)->IsOptionalOrNull()) {
                skipNullMembers.emplace_back(key);
            } else {
                filterNullMembers.emplace_back(key);
            }
        }

        // clang-format off
        castMap = Build<TCoSkipNullMembers>(Ctx, Pos)
            .Input(castMap)
            .Members().Add(std::move(skipNullMembers)).Build()
        .Done().Ptr();
        // clang-format on

        if (!filterNullMembers.empty()) {
            // clang-format off
            castMap = Build<TCoFilterNullMembers>(Ctx, Pos)
                .Input(castMap)
                .Members().Add(std::move(filterNullMembers)).Build()
            .Done().Ptr();
            // clang-format on
        }
    }

    for (const auto& remapTuple: remap) {
        const auto oldKey = std::get<0>(remapTuple).StringValue();
        const auto newKey = std::get<1>(remapTuple).StringValue();
        const ui32 joinKeyIndex = std::get<2>(remapTuple);
        Y_ENSURE(joinKeyIndex < joinKeys.size());
        Y_ENSURE(joinKeys[joinKeyIndex] == oldKey);
        joinKeys[joinKeyIndex] = newKey;
    }

    return castMap;
}

void TPhysicalJoinBuilder::PrepareJoinKeys(TVector<TString>& leftJoinKeys, TVector<TString>& rightJoinKeys, TModifyKeysList& remapLeft,
                                           TModifyKeysList& remapRight, THashMap<TString, TString>& leftColumnRemap,
                                           THashMap<TString, TString>& rightColumnRemap, TVector<TString>& leftJoinKeyRenames,
                                           TVector<TString>& rightJoinKeyRenames, const bool outer, const EJoinSide joinSide, const TTypeAnnotationContext& typesCtx) {
    THashSet<TString> seenLeftKeys;
    THashSet<TString> seenRightKeys;

    const auto joinKeys = Join.GetAllKeys();
    for (ui32 i = 0; i < joinKeys.size(); ++i) {
        const auto joinKeyPair = joinKeys[i];
        const auto leftKey = Names.Get(joinKeyPair.first);
        leftJoinKeys.emplace_back(leftKey);
        const auto rightKey = Names.Get(joinKeyPair.second);
        rightJoinKeys.emplace_back(rightKey);
        const bool duplicateLeftKey = !seenLeftKeys.insert(leftKey).second;
        const bool duplicateRightKey = !seenRightKeys.insert(rightKey).second;

        const auto leftKeyType = Join.GetLeftInput()->GetIUType(joinKeyPair.first, Ctx);
        const auto rightKeyType = Join.GetRightInput()->GetIUType(joinKeyPair.second, Ctx);
        Y_ENSURE(leftKeyType && rightKeyType, "No types for join keys");

        const bool keepOptional = outer || joinKeyPair.EqualNulls;

        const TTypeAnnotationNode* commonType = nullptr;
        if (joinSide == EJoinSide::Left) {
            commonType = JoinDryKeyType(keepOptional, leftKeyType, rightKeyType, Ctx);
        } else if (joinSide == EJoinSide::Right) {
            commonType = JoinDryKeyType(keepOptional, rightKeyType, leftKeyType, Ctx);
        } else {
            commonType = JoinCommonDryKeyType(Pos, keepOptional, leftKeyType, rightKeyType, Ctx, typesCtx);
        }

        if (commonType) {
            if (!IsSameAnnotation(*leftKeyType, *commonType) || duplicateLeftKey) {
                const TString rename = Names.GetTemporaryName(TString("_rbo_join_key_left_") + ToString(i) + "_");
                leftColumnRemap[leftKey] = rename;
                const auto joinKey = Ctx.NewAtom(Pos, leftKey);
                const auto renameKey = Ctx.NewAtom(Pos, rename);
                remapLeft.emplace_back(joinKey, renameKey, i, commonType);
                leftJoinKeyRenames.emplace_back(rename);
            }
            if (!IsSameAnnotation(*rightKeyType, *commonType) || duplicateRightKey) {
                const TString rename = Names.GetTemporaryName(TString("_rbo_join_key_right_") + ToString(i) + "_");
                rightColumnRemap[rightKey] = rename;
                const auto joinKey = Ctx.NewAtom(Pos, rightKey);
                const auto renameKey = Ctx.NewAtom(Pos, rename);
                remapRight.emplace_back(joinKey, renameKey, i, commonType);
                rightJoinKeyRenames.emplace_back(rename);
            }
        } else {
            // FIXME: Add support for keys with diff types.
            Y_ENSURE(false, "No common types for join keys.");
        }
    }
}

TExprNode::TPtr TPhysicalJoinBuilder::SqueezeJoinInputToDict(TExprNode::TPtr input, const ui32 width, const TVector<ui32>& joinKeys, const bool withPayloads) {
    // clang-format off
    return Ctx.Builder(Pos)
        .Callable("NarrowSqueezeToDict")
            .Add(0, input)
            .Lambda(1)
                .Params("items", width)
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    if (joinKeys.size() > 1U) {
                        auto list = parent.List();
                        for (ui32 i = 0U; i < joinKeys.size(); ++i)
                            list.Arg(i, "items", joinKeys[i]);
                        list.Seal();
                    } else {
                        parent.Arg("items", joinKeys.front());
                    }
                    return parent;
                })
            .Seal()
            .Lambda(2)
                .Params("items", width)
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    if (withPayloads) {
                        parent
                            .List()
                                .Args("items", width)
                            .Seal();
                    } else {
                        parent
                            .Callable("Void")
                        .Seal();
                    }
                    return parent;
                })
            .Seal()
            .List(3)
                .Atom(0, "Hashed")
                .Atom(1, withPayloads ? "Many" : "One")
                .Atom(2, "Compact")
            .Seal()
        .Seal().Build();
    // clang-format on
}

TExprNode::TPtr TPhysicalJoinBuilder::BuildMapJoin(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, TVector<TCoAtom>& leftColumnIdxs,
                                                   TVector<TCoAtom>& rightColumnIdxs, TVector<TCoAtom>& leftRenames, TVector<TCoAtom>& rightRenames,
                                                   TVector<TCoAtom>& leftKeyColumnNames, TVector<TCoAtom>& rightKeyColumnNames) {
    // clang-format off
    auto rightInputArg = Build<TCoArgument>(Ctx, Pos).Name("right_input").Done();
    return Build<TCoFlatMap>(Ctx, Pos)
        .Input(rightInput)
        .Lambda<TCoLambda>()
            .Args(rightInputArg)
            .Body<TCoMapJoinCore>()
                .LeftInput(leftInput)
                .RightDict(rightInputArg.Ptr())
                .JoinKind<TCoAtom>()
                    .Value(joinType)
                .Build()
                .LeftKeysColumns<TCoAtomList>()
                    .Add(leftColumnIdxs)
                .Build()
                .RightKeysColumns<TCoAtomList>()
                    .Add(rightColumnIdxs)
                .Build()
                .LeftRenames()
                    .Add(leftRenames)
                .Build()
                .RightRenames()
                    .Add(rightRenames)
                .Build()
                .LeftKeysColumnNames<TCoAtomList>()
                    .Add(leftKeyColumnNames)
                .Build()
                .RightKeysColumnNames<TCoAtomList>()
                    .Add(rightKeyColumnNames)
                .Build()
            .Build()
        .Build()
    .Done().Ptr();
    // clang-format on
}

void TPhysicalJoinBuilder::PrepareJoinFilters(TExprNode::TPtr& leftLambda, TExprNode::TPtr& rightLambda, TExprNode::TPtr& commonLambda,
                                              const TVector<TString>& leftInputColumns, const TVector<TString>& rightInputColumns,
                                              const TString& joinType) {
    TVector<TExpression> leftFilters;
    TVector<TExpression> rightFilters;
    TVector<TExpression> commonFilters;
    const auto leftIds = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 0);
    const auto rightIds = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 1);
    // Wide-row position of each input ID.
    TMappedIUs<ui32> leftInputs;
    TMappedIUs<ui32> rightInputs;
    for (ui32 i = 0; i < leftIds.size(); ++i) {
        leftInputs.Add(leftIds[i], i);
    }
    for (ui32 i = 0; i < rightIds.size(); ++i) {
        rightInputs.Add(rightIds[i], i);
    }

    TUnorderedIUs unwrapInputs;
    // Left hash join adds an optional layer to originally non-optional RHS fields.
    if (joinType == "Left") {
        for (const auto id : rightIds) {
            if (Join.GetRightInput()->GetIUType(id, Ctx)->GetKind() != ETypeAnnotationKind::Optional) {
                unwrapInputs.Add(id);
            }
        }
    }

    for (const auto& filterExpr : Join.JoinFilters) {
        if (filterExpr.GetInputIUs().IsSubsetOf(Join.GetLeftInput()->GetOutputIUs())) {
            leftFilters.push_back(filterExpr);
        } else if (filterExpr.GetInputIUs().IsSubsetOf(Join.GetRightInput()->GetOutputIUs())) {
            rightFilters.push_back(filterExpr);
        } else {
            commonFilters.push_back(filterExpr);
        }
    }

    auto leftFilter = leftFilters.size() ? MakeConjunction(leftFilters).Node : NPhysicalConvertionUtils::BuildVoidLambda(Ctx, Pos);
    leftLambda = NPhysicalConvertionUtils::ConvertToWideJoinFilter(leftFilter, leftInputs, unwrapInputs, leftInputColumns.size(), Ctx);

    auto rightFilter = rightFilters.size() ? MakeConjunction(rightFilters).Node : NPhysicalConvertionUtils::BuildVoidLambda(Ctx, Pos);
    rightLambda = NPhysicalConvertionUtils::ConvertToWideJoinFilter(rightFilter, rightInputs, unwrapInputs, rightInputColumns.size(), Ctx);

    // Cast/duplicate-key temporaries occupy wide slots but have no logical IDs.
    for (const auto& [id, position] : rightInputs.Items()) {
        leftInputs.Add(id, leftInputColumns.size() + position);
    }
    auto commonFilter = commonFilters.size() ? MakeConjunction(commonFilters).Node : NPhysicalConvertionUtils::BuildVoidLambda(Ctx, Pos);
    commonLambda = NPhysicalConvertionUtils::ConvertToWideJoinFilter(commonFilter, leftInputs, unwrapInputs,
        leftInputColumns.size() + rightInputColumns.size(), Ctx);
}

template <typename TJoinCore>
TExprNode::TPtr TPhysicalJoinBuilder::BuildHashJoinCore(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput,
    const TVector<TCoAtom>& leftKeyColumnIdxs, const TVector<TCoAtom>& rightKeyColumnIdxs,
    const TVector<TCoAtom>& leftKeyColumnNames, const TVector<TCoAtom>& rightKeyColumnNames,
    const TVector<TString>& leftInputColumns, const TVector<TString>& rightInputColumns, bool isReverseBlockJoin) {
    TVector<TCoNameValueTuple> joinSettings;
    if (isReverseBlockJoin) {
        // clang-format off
        joinSettings.push_back(
            Build<TCoNameValueTuple>(Ctx, Pos)
                .Name().Build("BuildSide")
                .Value<TCoAtom>().Build("Left")
            .Done());
        // clang-format on
    }

    auto addKeySetting = [&](TStringBuf name, size_t keyIndex) {
        // clang-format off
        joinSettings.push_back(
            Build<TCoNameValueTuple>(Ctx, Pos)
                .Name().Build(name)
                .Value<TCoUint32>()
                    .Literal().Build(ToString(keyIndex))
                    .Build()
            .Done());
        // clang-format on
    };

    // The mark keys of a mark join follow its join keys.
    const auto joinKeys = Join.GetAllKeys();
    for (size_t keyIndex = 0; keyIndex < joinKeys.size(); ++keyIndex) {
        if (joinKeys[keyIndex].EqualNulls) {
            addKeySetting("EqualNulls", keyIndex);
        }
        if (keyIndex >= Join.JoinKeys.Items().size()) {
            addKeySetting("MarkKeys", keyIndex);
        }
    }

    TExprNode::TPtr leftFilter;
    TExprNode::TPtr rightFilter;
    TExprNode::TPtr commonFilter;
    PrepareJoinFilters(leftFilter, rightFilter, commonFilter, leftInputColumns, rightInputColumns, joinType);

    // clang-format off
    return Build<TJoinCore>(Ctx, Pos)
        .LeftInput(leftInput)
        .RightInput(rightInput)
        .template JoinKind<TCoAtom>()
            .Value(Join.IsMarkJoin() ? TString("Mark") : joinType)
        .Build()
        .template LeftKeyColumns<TCoAtomList>()
            .Add(leftKeyColumnIdxs)
        .Build()
        .template RightKeyColumns<TCoAtomList>()
            .Add(rightKeyColumnIdxs)
        .Build()
        .template LeftKeysColumnNames<TCoAtomList>()
            .Add(leftKeyColumnNames)
        .Build()
        .template RightKeysColumnNames<TCoAtomList>()
            .Add(rightKeyColumnNames)
        .Build()
        .Settings()
            .Add(joinSettings)
        .Build()
        .LeftFilter(leftFilter)
        .RightFilter(rightFilter)
        .CommonFilter(commonFilter)
    .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr TPhysicalJoinBuilder::BuildGraceJoin(const TString& joinType, TExprNode::TPtr leftInput, TExprNode::TPtr rightInput,
                                                     TVector<TCoAtom>& leftColumnIdxs, TVector<TCoAtom>& rightColumnIdxs, TVector<TCoAtom>& leftRenames,
                                                     TVector<TCoAtom>& rightRenames, TVector<TCoAtom>& leftKeyColumnNames,
                                                     TVector<TCoAtom>& rightKeyColumnNames) {
    // clang-format off
    return Build<TCoGraceJoinCore>(Ctx, Pos)
        .LeftInput(leftInput)
        .RightInput(rightInput)
        .JoinKind<TCoAtom>()
            .Value(joinType)
        .Build()
        .LeftKeysColumns<TCoAtomList>()
            .Add(leftColumnIdxs)
        .Build()
        .RightKeysColumns<TCoAtomList>()
            .Add(rightColumnIdxs)
        .Build()
        .LeftRenames()
            .Add(leftRenames)
        .Build()
        .RightRenames()
            .Add(rightRenames)
        .Build()
        .LeftKeysColumnNames<TCoAtomList>()
            .Add(leftKeyColumnNames)
        .Build()
        .RightKeysColumnNames<TCoAtomList>()
            .Add(rightKeyColumnNames)
        .Build()
        .Flags().Build()
    .Done().Ptr();
    // clang-format on
}

NPhysicalConvertionUtils::TStageBody TPhysicalJoinBuilder::BuildPhysicalJoin(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput,
    EHashJoinImplementation implementation, const TTypeAnnotationContext& typesCtx) {
    const TPhysicalOpProps& props = Join.Props;
    const auto leftIUs = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 0);
    const auto rightIUs = NPhysicalConvertionUtils::GetLiveInputIUs(Join, 1);

    const bool useBlockHashJoin = implementation == EHashJoinImplementation::Block;
    const bool useScalarHashJoinFallback = implementation == EHashJoinImplementation::Scalar;
    const bool useBlockOrScalarHashJoin = useBlockHashJoin || useScalarHashJoinFallback;

    const auto joinType = GetValidJoinKind(Join.JoinKind);
    // A mark join outputs the mark instead of right columns.
    const bool rightSideEmpty = (joinType == "LeftSemi"sv || joinType == "LeftOnly"sv || Join.IsMarkJoin());

    const bool outer = !(joinType == "Inner"sv || joinType.EndsWith("Semi"));
    EJoinSide joinSide = EJoinSide::Both;
    if (joinType.StartsWith("Left"sv)) {
        joinSide = EJoinSide::Left;
    } else if (joinType.StartsWith("Right"sv)) {
        joinSide = EJoinSide::Right;
    }

    Y_ENSURE(props.JoinAlgo.has_value());
    auto joinAlgo = *(props.JoinAlgo);

    Y_ENSURE(!HasEqualNullsKey(Join.JoinKeys) || useBlockOrScalarHashJoin,
             "Join keys with IS NOT DISTINCT FROM semantics require BlockHashJoin or ScalarHashJoin");

    Y_ENSURE(Join.JoinFilters.empty() || useBlockOrScalarHashJoin,
             "Join filters require BlockHashJoin or ScalarHashJoin");

    // The mark join runs only in the block hash join, with the right side as the build side.
    Y_ENSURE(!Join.IsMarkJoin() || (useBlockHashJoin && joinAlgo != NKikimr::NKqp::EJoinAlgoType::ReverseBlockJoin),
             "A mark join requires the block hash join with the right build side");

    if (joinAlgo == NKikimr::NKqp::EJoinAlgoType::MapJoin && useBlockHashJoin) {
        joinAlgo = NKikimr::NKqp::EJoinAlgoType::GraceJoin;
    }

    if (joinAlgo != NKikimr::NKqp::EJoinAlgoType::MapJoin && joinAlgo != NKikimr::NKqp::EJoinAlgoType::GraceJoin &&
        joinAlgo != NKikimr::NKqp::EJoinAlgoType::ReverseBlockJoin) {
        YQL_CLOG(DEBUG, CoreDq) << "Join algo " << static_cast<int>(joinAlgo) << " has no physical implementation here taking GraceJoin";
        joinAlgo = NKikimr::NKqp::EJoinAlgoType::GraceJoin;
    }

    TModifyKeysList remapLeft;
    TModifyKeysList remapRight;
    THashMap<TString, TString> leftColumnRemap;
    THashMap<TString, TString> rightColumnRemap;
    TVector<TString> leftJoinKeys;
    TVector<TString> rightJoinKeys;
    TVector<TString> leftJoinKeyRenames;
    TVector<TString> rightJoinKeyRenames;
    TVector<TCoAtom> leftKeyColumnNames;
    TVector<TCoAtom> rightKeyColumnNames;

    PrepareJoinKeys(leftJoinKeys, rightJoinKeys, remapLeft, remapRight, leftColumnRemap, rightColumnRemap, leftJoinKeyRenames, rightJoinKeyRenames,
                    outer, joinSide, typesCtx);
    if (!remapLeft.empty()) {
        leftInput = PrepareJoinSide(leftInput, leftIUs, leftJoinKeys, remapLeft, !useBlockOrScalarHashJoin && (!outer || joinSide == EJoinSide::Right));
    }
    if (!remapRight.empty()) {
        rightInput = PrepareJoinSide(rightInput, rightIUs, rightJoinKeys, remapRight, !useBlockOrScalarHashJoin && (!outer || joinSide == EJoinSide::Left));
    }

    // Prepare inputs.
    const auto joinOutputs = NPhysicalConvertionUtils::BuildNameSet(NPhysicalConvertionUtils::GetLiveOutputIUs(Join), Names);

    TVector<TString> leftInputColumns;
    THashSet<TString> leftOutputColumns;
    for (const auto& leftCol : leftIUs) {
        const auto column = Names.Get(leftCol);
        leftInputColumns.push_back(column);
        if (joinOutputs.contains(column)) {
            leftOutputColumns.insert(column);
        }
    }
    leftInputColumns.insert(leftInputColumns.end(), leftJoinKeyRenames.begin(), leftJoinKeyRenames.end());

    TVector<TString> rightInputColumns;
    THashSet<TString> rightOutputColumns;
    for (const auto& rightCol : rightIUs) {
        const auto column = Names.Get(rightCol);
        rightInputColumns.push_back(column);
        if (joinOutputs.contains(column)) {
            rightOutputColumns.insert(column);
        }
    }
    rightInputColumns.insert(rightInputColumns.end(), rightJoinKeyRenames.begin(), rightJoinKeyRenames.end());

    // Prepare join keys.
    TVector<TCoAtom> leftColumnIdxs;
    for (const auto& leftKey : leftJoinKeys) {
        const auto leftIdx = std::distance(leftInputColumns.begin(), std::find(leftInputColumns.begin(), leftInputColumns.end(), leftKey));
        leftColumnIdxs.push_back(Build<TCoAtom>(Ctx, Pos).Value(leftIdx).Done());
        leftKeyColumnNames.push_back(Build<TCoAtom>(Ctx, Pos).Value(leftKey).Done());
    }

    TVector<TCoAtom> rightColumnIdxs;
    TVector<ui32> rightJoinKeyIdxs;
    for (const auto& rightKey : rightJoinKeys) {
        const auto rightIdx = std::distance(rightInputColumns.begin(), std::find(rightInputColumns.begin(), rightInputColumns.end(), rightKey));
        rightColumnIdxs.push_back(Build<TCoAtom>(Ctx, Pos).Value(rightIdx).Done());
        rightKeyColumnNames.push_back(Build<TCoAtom>(Ctx, Pos).Value(rightKey).Done());
        rightJoinKeyIdxs.push_back(rightIdx);
    }

    // LeftSemi/LeftOnly emit no right columns.
    ui32 outputIdx = 0;
    TVector<TString> joinOutputColumns;
    TVector<TCoAtom> leftRenames;
    for (ui32 i = 0; i < leftInputColumns.size(); ++i) {
        if (leftOutputColumns.contains(leftInputColumns[i])) {
            leftRenames.push_back(Build<TCoAtom>(Ctx, Pos).Value(i).Done());
            leftRenames.push_back(Build<TCoAtom>(Ctx, Pos).Value(outputIdx++).Done());
            joinOutputColumns.push_back(leftInputColumns[i]);
        }
    }

    TVector<TCoAtom> rightRenames;
    if (!rightSideEmpty) {
        for (ui32 i = 0; i < rightInputColumns.size(); ++i) {
            if (rightOutputColumns.contains(rightInputColumns[i])) {
                rightRenames.push_back(Build<TCoAtom>(Ctx, Pos).Value(i).Done());
                rightRenames.push_back(Build<TCoAtom>(Ctx, Pos).Value(outputIdx++).Done());
                joinOutputColumns.push_back(rightInputColumns[i]);
            }
        }
    }

    // clang-format off
    leftInput = Build<TCoToFlow>(Ctx, Pos)
        .Input(leftInput)
    .Done().Ptr();

    rightInput = Build<TCoToFlow>(Ctx, Pos)
        .Input(rightInput)
    .Done().Ptr();
    // clang-format on

    leftInput = NPhysicalConvertionUtils::BuildExpandMapForNarrowInput(leftInput, leftInputColumns, Ctx, Names);
    rightInput = NPhysicalConvertionUtils::BuildExpandMapForNarrowInput(rightInput, rightInputColumns, Ctx, Names);

    if (useBlockHashJoin) {
        // clang-format off
        leftInput = Build<TCoWideToBlocks>(Ctx, Pos)
            .Input<TCoFromFlow>()
                .Input(leftInput)
            .Build()
        .Done().Ptr();

        rightInput = Build<TCoWideToBlocks>(Ctx, Pos)
            .Input<TCoFromFlow>()
                .Input(rightInput)
            .Build()
        .Done().Ptr();
        // clang-format on
    }

    TExprNode::TPtr phyJoin;
    switch (joinAlgo) {
        case NKikimr::NKqp::EJoinAlgoType::MapJoin: {
            phyJoin = BuildMapJoin(joinType, leftInput, SqueezeJoinInputToDict(rightInput, rightInputColumns.size(), rightJoinKeyIdxs, !rightSideEmpty),
                                   leftColumnIdxs, rightColumnIdxs, leftRenames, rightRenames, leftKeyColumnNames, rightKeyColumnNames);
            break;
        }
        case NKikimr::NKqp::EJoinAlgoType::GraceJoin:
        case NKikimr::NKqp::EJoinAlgoType::ReverseBlockJoin: {
            const bool isReverseBlockJoin = joinAlgo == NKikimr::NKqp::EJoinAlgoType::ReverseBlockJoin;
            if (useBlockHashJoin) {
                phyJoin = BuildHashJoinCore<TDqBlockHashJoinCore>(joinType, leftInput, rightInput, leftColumnIdxs, rightColumnIdxs,
                    leftKeyColumnNames, rightKeyColumnNames, leftInputColumns, rightInputColumns, isReverseBlockJoin);
            } else if (useScalarHashJoinFallback) {
                phyJoin = BuildHashJoinCore<TDqScalarHashJoinCore>(joinType, leftInput, rightInput, leftColumnIdxs, rightColumnIdxs,
                    leftKeyColumnNames, rightKeyColumnNames, leftInputColumns, rightInputColumns, isReverseBlockJoin);
            } else {
                phyJoin = BuildGraceJoin(joinType, leftInput, rightInput, leftColumnIdxs, rightColumnIdxs, leftRenames, rightRenames,
                    leftKeyColumnNames, rightKeyColumnNames);
            }
            break;
        }
        default: {
            Y_ENSURE(false, "Unsupported join algo.");
            break;
        }
    }

    if (useBlockHashJoin) {
        // clang-format off
        phyJoin = Build<TCoToFlow>(Ctx, Pos)
            .Input<TCoWideFromBlocks>()
                .Input(phyJoin)
            .Build()
        .Done().Ptr();
        // clang-format on
    }

    if (useBlockOrScalarHashJoin) {
        if (Join.MarkOutput) {
            leftInputColumns.push_back(Names.Get(*Join.MarkOutput));
        } else if (!rightSideEmpty) {
            leftInputColumns.insert(leftInputColumns.end(), rightInputColumns.begin(), rightInputColumns.end());
        }
        return NPhysicalConvertionUtils::BuildLiveWideBody(phyJoin, leftInputColumns, joinOutputs, Ctx);
    }

    return NPhysicalConvertionUtils::BuildLiveWideBody(phyJoin, joinOutputColumns, joinOutputs, Ctx);
}

NPhysicalConvertionUtils::TStageBody TPhysicalJoinBuilder::BuildPhysicalOp(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput,
    EHashJoinImplementation implementation, const TTypeAnnotationContext& typesCtx) {
    const auto joinKind = to_lower(Join.JoinKind);
    if (joinKind == "cross" && implementation == EHashJoinImplementation::None) {
        // Cross join is built as a narrow FlatMap over structs.
        return NPhysicalConvertionUtils::TStageBody::Narrow(BuildCrossJoin(leftInput, rightInput));
    }

    Y_ENSURE(joinKind == "inner" || joinKind == "left" || joinKind == "leftonly" || joinKind == "leftsemi" ||
             joinKind == "full" || joinKind == "exclusion" || joinKind == "cross" || joinKind == "leftmark");

    return BuildPhysicalJoin(leftInput, rightInput, implementation, typesCtx);
}
