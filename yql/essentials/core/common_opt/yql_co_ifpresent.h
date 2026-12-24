#pragma once

#include <yql/essentials/ast/yql_expr.h>

namespace NYql {

struct TOptimizeContext;
struct TTypeAnnotationContext;

enum class EIfPresentFinalRewrite {
    None,
    ConvertToFlatMap,
    PullUpIndependentInputs,
};

template <EIfPresentFinalRewrite FinalRewrite>
TExprNode::TPtr OptimizeIfPresent(const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& types, const TOptimizeContext* optCtx = nullptr);

} // namespace NYql
