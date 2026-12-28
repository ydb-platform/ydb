#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NYql {

struct TYqlUnionByName {
    TColumnOrder Order;
    TExprNode::TListType Renames;
    TVector<const TStructExprType*> Types;
};

// Resolve Spark-compatible names and build per-input normalization lambdas and types.
TMaybe<TYqlUnionByName> BuildYqlUnionByName(
    const TExprNode& settings, const TExprNode::TListType& inputs,
    TExprContext& ctx, const TTypeAnnotationContext& types);

// A struct field matched to its bound star column, if there is one.
struct TSqlStarItem {
    // Physical field read from the struct.
    const TItemExprType* Field;
    // Resolved source name before TColumnOrder disambiguates repeated fields.
    TString SourceName;
    // Declared output name. Absent for a field outside the bound column list.
    TMaybe<TStringBuf> OutputName;
    // A bound name pair names the output independently of its source.
    bool HasExplicitOutputName = false;
};

// Resolve a bound source name against the stage's input row. The second argument is an explicit output name.
using TSqlStarSourceResolver = std::function<TString(TStringBuf, TMaybe<TStringBuf>)>;

// Match fields in bound column order and append unlisted fields in struct order.
TVector<TSqlStarItem> GetSqlStarItems(
    const TStructExprType& type,
    const TExprNode& columns,
    const TSqlStarSourceResolver& resolveSource = {},
    TColumnOrder* outputOrder = nullptr);

using TAggsRewriter = std::function<TExprNode::TPtr(TExprNode::TPtr arg, TExprNode::TPtr row)>;

TExprNode::TPtr ExpandYqlTraitsFactory(
    const TExprNode::TPtr& factory,
    TExprNode::TPtr listType,
    TExprNode::TListType extractors,
    TExprContext& ctxExpr,
    TTypeAnnotationContext& ctxTypes);

size_t DefValIndex(const TExprNode::TPtr& traits);

TExprNode::TPtr ExpandResultType(
    const TExprNode::TPtr& traits,
    const TExprNode::TPtr& body,
    TExprContext& ctxExpr);

TExprNode::TPtr ExpandSqlWindowCall(
    const TExprNode::TPtr& call,
    TExprNode::TPtr listType,
    TExprNode::TPtr keyExtractor,
    TAggsRewriter rewrite,
    TExprContext& ctxExpr,
    TTypeAnnotationContext& ctxTypes);

} // namespace NYql
