#pragma once

#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>

namespace NKikimr::NKqp::NOpt {

struct TKqpOptimizeContext;

struct TReadMatch {
    NYql::NNodes::TMaybeNode<NYql::NNodes::TKqlReadTableIndex> Read;
    NYql::NNodes::TMaybeNode<NYql::NNodes::TKqlReadTableIndexRanges> ReadRanges;

    static TReadMatch Match(NYql::NNodes::TExprBase expr);
    static TReadMatch MatchIndexedRead(NYql::NNodes::TExprBase expr, const TKqpOptimizeContext& kqpCtx);
    static TReadMatch MatchSyncVectorKMeansTreeRead(const NYql::NNodes::TExprBase& node, const TKqpOptimizeContext& kqpCtx);
    static TReadMatch MatchJsonRead(const NYql::NNodes::TExprBase& node, const TKqpOptimizeContext& kqpCtx);

    operator bool() const;
    NYql::NNodes::TKqpTable Table() const;
    NYql::NNodes::TCoAtom Index() const;
    NYql::NNodes::TCoAtomList Columns() const;
    NYql::TPositionHandle Pos() const;
    NYql::NNodes::TCoNameValueTupleList Settings() const;
    bool FullScan() const;

    NYql::NNodes::TExprBase BuildRead(NYql::TExprContext& ctx, NYql::NNodes::TKqpTable tableMeta,
        NYql::NNodes::TCoAtomList columns,
        const NYql::NNodes::TMaybeNode<NYql::NNodes::TCoNameValueTupleList>& settings = {}) const;
};

NYql::NNodes::TCoAtomList MergeColumns(const NYql::NNodes::TCoAtomList& columns, const TVector<TString>& extraColumns,
    NYql::TExprContext& ctx);

TVector<std::pair<TString, NYql::TExprNode::TPtr>> ExtractRangePrefix(const TReadMatch& read,
    TConstArrayRef<TString> prefixColumns);

NYql::NNodes::TCoLambda NewLambdaFrom(NYql::TExprContext& ctx, NYql::TPositionHandle pos,
    NYql::TNodeOnNodeOwnedMap& replaces, const NYql::TExprNode& args, const NYql::NNodes::TExprBase& body);

} // namespace NKikimr::NKqp::NOpt
