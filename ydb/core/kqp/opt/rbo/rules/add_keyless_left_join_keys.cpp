#include "kqp_rules_include.h"

namespace NKikimr::NKqp {

bool TAddKeylessLeftJoinKeysRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Join) {
        return false;
    }
    const auto& join = CastOperator<TOpJoin>(*input);
    return join.JoinKind == "Left" && join.JoinKeys.Items().empty();
}

bool TAddKeylessLeftJoinKeysRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!QuickMatch(input)) {
        return false;
    }
    const auto join = CastOperator<TOpJoin>(input);

    // FIXME: Physical LEFT JOINs need equality keys. Use matching non-null constants until
    // they support keyless joins directly, preserving left rows when the RHS is empty.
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
