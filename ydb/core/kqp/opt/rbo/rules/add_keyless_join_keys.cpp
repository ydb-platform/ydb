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

    // A native outer, semi or anti join can evaluate its ON filter without keys.
    if (!join->JoinFilters.empty() && CanUseBlockHashJoin(*join, ctx)) {
        return false;
    }

    // CBO and non-block joins still need matching non-null equality keys.
    AddConstantJoinKeys(*join, /*match=*/true, ctx, props);
    return true;
}

} // namespace NKikimr::NKqp
