#include "kqp_rules_include.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {
namespace {

bool IsBoolLiteral(const TExpression& filter, TStringBuf value) {
    const auto body = filter.GetExpressionBody();
    return body->IsCallable("Bool") && body->Head().Content() == value;
}

} // namespace

bool TSimplifyJoinFiltersRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Join) {
        return false;
    }
    const auto& join = CastOperator<TOpJoin>(*input);
    return !join.JoinFilters.empty() || (join.JoinKind == "Inner" && join.JoinKeys.Items().empty());
}

bool TSimplifyJoinFiltersRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!QuickMatch(input)) {
        return false;
    }
    auto& join = CastOperator<TOpJoin>(*input);
    const auto filterCount = join.JoinFilters.size();
    EraseIf(join.JoinFilters, [](const TExpression& filter) { return IsBoolLiteral(filter, "true"); });
    // Either simplification or pushdown can remove the last condition.
    if (join.JoinKind == "Inner" && join.JoinKeys.Items().empty() && join.JoinFilters.empty()) {
        join.JoinKind = "Cross";
        return true;
    }
    // Neither input of a full join can be filtered out. Unequal keys preserve
    // every row without evaluating a zero-argument filter on every pair.
    if (join.JoinKind == "Full" && join.JoinKeys.Items().empty() &&
        AnyOf(join.JoinFilters, [](const TExpression& filter) { return IsBoolLiteral(filter, "false"); })) {
        join.JoinFilters.clear();
        AddConstantJoinKeys(join, /*match=*/false, ctx, props);
        return true;
    }
    return join.JoinFilters.size() != filterCount;
}

} // namespace NKikimr::NKqp
