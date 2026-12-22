#pragma once

#include "type_ann_impl.h"
#include "type_ann_sql.h"

namespace NYql::NTypeAnnImpl {

struct TYqlFromSettings {
    bool IsExplicitlyColumnOrdered = false;

    static TMaybe<TYqlFromSettings> Parse(const TExprNode::TPtr& settings, TExtContext& ctx);
};

struct TYqlColumnOrderItem {
    TString Content;
    bool IsSynthetic = false;

    friend bool operator==(const TYqlColumnOrderItem& lhs, const TYqlColumnOrderItem& rhs) = default;
    friend bool operator!=(const TYqlColumnOrderItem& lhs, const TYqlColumnOrderItem& rhs) = default;
};

struct TYqlResultItemLabel: TYqlColumnOrderItem {
    TPositionHandle Position;
    bool IsShadowingWarning = false;
};

using TYqlColumnOrder = TVector<TYqlColumnOrderItem>;

IGraphTransformer::TStatus PromoteYqlAggOptions(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

TVector<TExprNode::TPtr> InferYqlGroupRefTypes(
    const TExprNode& groupExprs, const TExprNode& groupSets, TExprContext& ctx);

TVector<TExprNode::TPtr> InferYqlGroupRefTypes(
    TArrayRef<const TExprNode*> keys, const TExprNode& groupSets, TExprContext& ctx);

IGraphTransformer::TStatus InferYqlImplicitUsingJoinColumns(
    const TExprNode::TPtr& predicate,
    const TInputs& groupInputs,
    const TVector<ui32>& lhsIndexes,
    const TVector<ui32>& rhsIndexes,
    TVector<std::pair<TString, TString>>& implicitUsing,
    TExtContext& ctx);

IGraphTransformer::TStatus YqlSelectWriteOptionsWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus InferYqlUnionByNameType(
    const TExprNode& settings, const TExprNode::TListType& children,
    TColumnOrder& order, const TStructExprType*& type, TExtContext& ctx, bool& isUniversal);

IGraphTransformer::TStatus InferYqlInferUnionType(
    TPositionHandle pos,
    const TExprNode::TListType& children,
    TColumnOrder& resultColumnOrder,
    const TStructExprType*& resultStructType,
    TExtContext& ctx,
    bool& areColumnsOrdered,
    bool& isUniversal);

/// NB: this is a light version only for a simple and sound static analysis.
TMaybe<TYqlColumnOrder> InferYqlSimpleColumnOrder(const TExprNode::TPtr& input);

IGraphTransformer::TStatus ValidateYqlExplicitColumnOrders(
    const TExprNode::TPtr& input,
    TExprNode::TPtr& output,
    TExtContext& ctx,
    TPositionHandle position,
    const TVector<TPositionHandle>& expectedPositions,
    const TVector<TString>& expectedOrder,
    const TYqlColumnOrder& actualOrder);

IGraphTransformer::TStatus ValidateYqlWarnShadow(
    const TExprNode::TPtr& input,
    TExprNode::TPtr& output,
    TExtContext& ctx,
    const TInputs& inputs);

IGraphTransformer::TStatus YqlColumnOrTypeWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

TExprNode::TPtr BuildYqlColumnOrAccessRef(
    const TExprNode::TPtr& node,
    const THashSet<TString>& possibleAliases,
    TExprContext& ctx);

IGraphTransformer::TStatus YqlColumnRefOrAccessWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx);

IGraphTransformer::TStatus FinalizeYqlColumnRefs(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

bool IsYqlInSubLink(const TExprNode& input);

IGraphTransformer::TStatus ValidateYqlSubLinkSettings(
    const TExprNode::TPtr& input,
    TContext& ctx,
    bool& isUniversal);

IGraphTransformer::TStatus ValidateYqlSublinkInCollectionItemsNullable(
    const TExprNode::TPtr& input,
    TExprNode::TPtr& output,
    TContext& ctx,
    const TTypeAnnotationNode* lookupType,
    const TTypeAnnotationNode* collectionItemType);

TExprNode::TPtr RebuildLambdaYqlWin(
    const TExprNode::TPtr& node,
    const TExprNode::TPtr& row,
    const TExprNode* windows,
    TExprContext& ctx);

bool ValidateYqlAggregationFactoryArity(const TExprNode& input, size_t extractorCount, TExtContext& ctx);

TExprNode::TPtr ExpandYqlAggregationTraits(
    const TExprNode::TPtr& input, ui32 argumentsOffset, TExtContext& ctx);

IGraphTransformer::TStatus YqlAggFactoryWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus YqlAggWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus YqlWinFactoryWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus YqlAggWinWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus YqlWinWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

IGraphTransformer::TStatus YqlFlattenWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx);

} // namespace NYql::NTypeAnnImpl
