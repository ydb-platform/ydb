#include "kqp_rules_include.h"

namespace NKikimr {
namespace NKqp {

bool TPushFilterUnderMapRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Filter &&
        input->GetChildren().front()->Kind == EOperator::Map;
}

TIntrusivePtr<IOperator> TPushFilterUnderMapRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {

    if (input->Kind != EOperator::Filter) {
        return input;
    }

    auto filter = CastOperator<TOpFilter>(input);
    if (filter->GetInput()->Kind != EOperator::Map) {
        return input;
    }

    auto map = CastOperator<TOpMap>(filter->GetInput());

    auto conjuncts = filter->GetFilterExpression().SplitConjunct();
    TVector<TExpression> pushedFilters;
    TVector<TExpression> remainingFilters;

    const auto& newMapColumns = map->GetMapElements().Keys();
    const auto& inputs = map->GetInput()->GetOutputIUs();
    // A UNION with nullable outputs can wrap a non-nullable input (including
    // another UNION) in Map(optional = Just(column)). The normal dependency
    // check below would stop its filter at that map, preventing pushdown into
    // the inner UNION's reads. Substitute this conversion into the predicate
    // while retaining the map to provide correctly typed values to other users.
    TSubstitutions optionalInputs;
    for (const auto& [id, element] : map->GetMapElements().Items()) {
        const auto& expr = element.GetExpression();
        // Just(input-column) is total and deterministic, so duplicating it is
        // safe. Arbitrary computations may fail or be non-repeatable; subplans
        // also have their own evaluation scope. Do not substitute those.
        if (expr.IsSingleCallable({"Just"}) && !ReferencesUnresolvedSubplan(expr, props)) {
            const auto source = GetMemberId(expr.GetExpressionBody()->Head());
            if (inputs.Contains(source)) {
                optionalInputs.Add(id, source);
            }
        }
    }

    for (const auto & c : conjuncts) {
        if (ReferencesUnresolvedSubplan(c, props)) {
            remainingFilters.push_back(c);
            continue;
        }

        TNodeOnNodeOwnedMap replacements;
        if (c.GetRawInputIUs().HasAny(optionalInputs.Keys())) {
            const auto* row = c.GetLambda()->Head().HeadPtr().Get();
            VisitExpr(c.GetExpressionBody(), [&](const TExprNode::TPtr& node) {
                // Match this predicate's row by identity, not same-named
                // fields belonging to nested structs or local lambda rows.
                if (!node->IsCallable("Member") || node->HeadPtr().Get() != row) {
                    return true;
                }
                if (const auto* source = optionalInputs.Find(GetMemberId(*node))) {
                    auto member = ctx.ExprCtx.ChangeChild(*node, 1, ctx.ExprCtx.NewAtom(node->Tail().Pos(), *source));
                    replacements.emplace(node.Get(), ctx.ExprCtx.NewCallable(node->Pos(), "Just", {std::move(member)}));
                }
                return false;
            });
        }
        // Rebind the rewritten body to a fresh row argument: the predicate now
        // consumes the map's input schema, while the map keeps its output types.
        auto rewritten = replacements.empty() ? c : TExpression(
            ctx.ExprCtx.ReplaceNodes(c.GetExpressionBody(), replacements), &ctx.ExprCtx, &props);
        if (!rewritten.GetInputIUs(false, true).HasAny(newMapColumns)) {
            pushedFilters.push_back(std::move(rewritten));
        } else {
            // A conjunct that still needs a computed map output stays intact;
            // independent conjuncts can nevertheless move below the map.
            remainingFilters.push_back(c);
        }
    }

    if (pushedFilters.empty()) {
        return input;
    }

    filter->SetInput(map->GetInput());
    filter->SetFilterExpression(MakeConjunction(pushedFilters, props.PgSyntax));
    map->SetInput(filter);

    if (remainingFilters.size()) {
        auto pushedFilterExpr = MakeConjunction(remainingFilters, props.PgSyntax);
        return MakeIntrusive<TOpFilter>(map, map->Pos, pushedFilterExpr);
    } else {
        return map;
    }
}
}
}
