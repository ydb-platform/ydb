#include "kqp_rules_include.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {
namespace {

void AddConstantJoinKeys(TOpJoin& join, bool match, TRBOContext& ctx, TPlanProps& props) {
    const auto leftKey = props.InfoUnitRegistry.AddGenerated("left_join_key");
    const auto rightKey = props.InfoUnitRegistry.AddGenerated("right_join_key");
    TMapIUs leftColumns, rightColumns;
    leftColumns.Add(leftKey, MakeConstant("Uint64", "0", join.Pos, &ctx.ExprCtx));
    rightColumns.Add(rightKey, MakeConstant("Uint64", match ? "0" : "1", join.Pos, &ctx.ExprCtx));
    join.SetLeftInput(MakeIntrusive<TOpMap>(join.GetLeftInput(), join.Pos, std::move(leftColumns)));
    join.SetRightInput(MakeIntrusive<TOpMap>(join.GetRightInput(), join.Pos, std::move(rightColumns)));
    join.JoinKeys.Add(leftKey, rightKey);
}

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

bool TAddKeylessJoinKeysRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Join) {
        return false;
    }
    const auto& join = CastOperator<TOpJoin>(*input);
    return join.JoinKeys.Items().empty() &&
        (join.JoinKind == "Left" || join.JoinKind == "LeftSemi" || join.JoinKind == "LeftOnly" || join.JoinKind == "Full");
}

bool TAddKeylessJoinKeysRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!QuickMatch(input)) {
        return false;
    }
    const auto join = CastOperator<TOpJoin>(input);

    // Filtered joins stay out of CBO and can run directly without equality keys.
    if (!join->JoinFilters.empty() && CanUseBlockHashJoin(*join, ctx)) {
        return false;
    }

    // CBO and non-block joins still need matching non-null equality keys.
    AddConstantJoinKeys(*join, /*match=*/true, ctx, props);
    return true;
}

} // namespace NKikimr::NKqp
