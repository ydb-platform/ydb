#include "kqp_rules_include.h"

namespace NKikimr::NKqp {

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

    // FIXME: Physical outer/semi/only joins need equality keys. Use matching non-null
    // constants until they support keyless joins directly. LEFT ONLY needs matching
    // constants too: any RHS row satisfying the residual filters must exclude the LHS row.
    const auto leftKey = props.InfoUnitRegistry.AddGenerated("left_join_key");
    const auto rightKey = props.InfoUnitRegistry.AddGenerated("right_join_key");
    TMapIUs leftColumns, rightColumns;
    leftColumns.Add(leftKey, MakeConstant("Uint64", "0", join->Pos, &ctx.ExprCtx));
    rightColumns.Add(rightKey, MakeConstant("Uint64", "0", join->Pos, &ctx.ExprCtx));
    join->SetLeftInput(MakeIntrusive<TOpMap>(join->GetLeftInput(), join->Pos, std::move(leftColumns)));
    join->SetRightInput(MakeIntrusive<TOpMap>(join->GetRightInput(), join->Pos, std::move(rightColumns)));
    join->JoinKeys.Add(leftKey, rightKey);
    return true;
}

} // namespace NKikimr::NKqp
