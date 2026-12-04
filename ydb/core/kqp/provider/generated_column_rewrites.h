#pragma once

#include <yql/essentials/core/yql_expr_optimize.h>

#include <optional>

namespace NYql {

TAstParseResult RewriteGeneratedColumnBindings(const TAstParseResult& ast);

std::optional<IGraphTransformer::TStatus> AnnotateGeneratedColumnBuiltin(
    const TExprNode& node, TExprNode::TPtr& output, TExprContext& ctx);

IGraphTransformer::TStatus StabilizeGeneratedColumnExpression(TExprNode::TPtr& lambda, TExprContext& ctx);

} // namespace NYql
