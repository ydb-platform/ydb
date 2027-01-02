#pragma once

#include "../eval/kqp_eval.h"

#include <yql/essentials/ast/yql_expr.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <functional>
#include <optional>
#include <tuple>

namespace NKikimr::NKqp {

class TExpression;
class TInfoUnitRegistry;
struct TPlanProps;

// Share one context across a plan's operators, result sets and output views.
class TExplainContext {
public:
    // Fix the spelling for the lifetime of the expression cache. An empty
    // renderer uses ordinary quoted EXPLAIN identifiers.
    using TColumnRenderer = std::function<TString(const TInfoUnitRegistry&, ui32)>;
    explicit TExplainContext(bool enableCompilerOptimizations = false, TColumnRenderer renderColumn = {});
    const TColumnRenderer RenderColumn;
    const bool EnableCompilerOptimizations;
    ~TExplainContext();
    NEval::TSession& Evaluation() noexcept;

    enum class EExpressionUse { Value, Predicate };
    TString FormatExpression(const TExpression& expression, const TInfoUnitRegistry& registry,
                              EExpressionUse use = EExpressionUse::Value);
    // A row-independent expression, e.g. a computed range bound or read limit.
    TString FormatScalar(const NYql::TExprNode::TPtr& node);

    TString DescribeOpaqueExpression(const NYql::TExprNode::TPtr& node);
    TString UnknownExpressionName(const NYql::TExprNode::TPtr& node);
    TString DescribeUnknownExpression(const NYql::TExprNode::TPtr& node);

private:
    struct TUnknownExpression {
        TString Name;
        std::optional<TString> Description;
    };

    // Retain nodes so their addresses cannot be reused during this render.
    THashMap<NYql::TExprNode::TPtr, TUnknownExpression> UnknownExpressions_;
    // A render uses frozen bindings. The same AST may appear under different
    // result-set registries or subplan bindings. Reuse its first rendering in both views.
    // A predicate rejects NULL. The same expression in a projection must
    // still distinguish a NULL result from false.
    using TExpressionKey = std::tuple<NYql::TExprNode::TPtr, const TInfoUnitRegistry*, const TPlanProps*, EExpressionUse>;
    TString Render(const TExpressionKey& key);
    THashMap<TExpressionKey, TString> RenderedExpressions_;
    size_t RemainingExpressionVisits_ = 64 * 1024;
    size_t RemainingExpressionBytes_ = 1024 * 1024;
    NEval::TSession Evaluation_;
    size_t RemainingNodes_ = 64 * 1024;
};

} // namespace NKikimr::NKqp
