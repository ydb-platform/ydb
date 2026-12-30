#pragma once
#include <ydb/library/yql/providers/common/pushdown/predicate_node.h>
#include <ydb/library/yql/providers/common/pushdown/settings.h>

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/expr_nodes_gen/yql_expr_nodes_gen.h>

namespace NYql::NPushdown {

// Collects subpredicate that we can then push down
void CollectPredicates(TExprContext& ctx, const NNodes::TExprBase& predicate, TPredicateNode& predicateTree, const NNodes::TExprBase& lambdaArg,
    const NNodes::TExprBase& lambdaBody, const TSettings& settings);

[[nodiscard]] bool TestExprForPushdown(
    TExprContext& ctx, const NNodes::TExprBase& lambdaArg, const NNodes::TExprBase& lambdaBody, const TSettings& settings);

// Match the forms produced by type annotation of ListHead for plain and optional lists.
NNodes::TMaybeNode<NNodes::TExprBase> ExtractListHeadInput(const NNodes::TExprBase& node);

struct TLikeSettings {
    bool CaseSensitive = true;
    TExprNodePtr Haystack;
    TExprNodePtr Pattern;
    TExprNodePtr Escape;
};

std::optional<TLikeSettings> ExtractLikeSettings(const NNodes::TExprBase& node);

}   // namespace NYql::NPushdown
