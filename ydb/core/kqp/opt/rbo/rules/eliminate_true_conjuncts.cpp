#include "kqp_rules_include.h"

#include <yql/essentials/core/yql_opt_utils.h>

#include <util/string/cast.h>

#include <vector>

namespace NKikimr::NKqp {

bool TEliminateTrueConjunctsRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Filter) {
        return false;
    }
    const auto body = CastOperator<TOpFilter>(*input).GetFilterExpression().GetExpressionBody();
    return body->IsCallable("And") || body->IsCallable("Bool");
}

bool TEliminateTrueConjunctsRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    const auto filter = CastOperator<TOpFilter>(input);
    const auto body = filter->GetFilterExpression().GetExpressionBody();

    // A literal true would otherwise produce an unbounded range on the first key.
    TExprNode::TListType terms;
    NYql::GetAndTerms(body, terms);
    const auto removed = std::erase_if(terms, [](const auto& term) {
        // Constant folding can spell true as Bool("1").
        return term->IsCallable("Bool") && FromString<bool>(term->Head().Content());
    });
    if (!removed) {
        return false;
    }

    if (terms.empty()) {
        input = filter->GetInput();
    } else {
        auto predicate = terms.size() == 1 ? terms.front() : ctx.ExprCtx.ChangeChildren(*body, std::move(terms));
        filter->SetFilterExpression(TExpression(std::move(predicate), &ctx.ExprCtx, &props));
    }
    return true;
}

} // namespace NKikimr::NKqp
