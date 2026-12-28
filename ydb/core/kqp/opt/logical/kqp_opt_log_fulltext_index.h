#pragma once

#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>

#include <optional>

namespace NKikimr::NKqp::NOpt {

struct THybridFulltextScore {
    TString Column;
    NYql::TExprNode::TPtr Query;
    NYql::TExprNode::TPtr NamedOptions;
};

std::optional<THybridFulltextScore> ParseHybridFulltextScore(const NYql::TExprNode::TPtr& node, NYql::TExprContext& ctx,
    TStringBuf branchId, TString& error);

TVector<NYql::NNodes::TCoNameValueTuple> BuildFulltextNamedSettings(const NYql::TExprNode::TPtr& namedOptions,
    NYql::TExprContext& ctx, NYql::TPositionHandle pos);

} // namespace NKikimr::NKqp::NOpt
