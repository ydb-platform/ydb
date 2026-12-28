#include "kqp_cbo_trees.h"
#include "kqp_rules_include.h"

namespace NKikimr {
namespace NKqp {

bool TBuildInitialCBOTreeRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join;
}

// Start a tree when neither input has a join to merge, looking through
// one filter just as the expansion rule does.
TIntrusivePtr<IOperator> TBuildInitialCBOTreeRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {
    Y_UNUSED(ctx);
    Y_UNUSED(props);

    auto containsJoins = [](const TIntrusivePtr<IOperator>& op) {
        const auto& child = op->Kind == EOperator::Filter ? CastOperator<TOpFilter>(*op).GetInput() : op;
        return child->Kind == EOperator::CBOTree ||
            (child->Kind == EOperator::Join && !IsCBOJoinBoundary(CastOperator<TOpJoin>(*child)));
    };

    if (input->Kind == EOperator::Join) {
        const auto& join = CastOperator<TOpJoin>(*input);
        if (join.JoinFilters.empty() && !IsCBOJoinBoundary(join) &&
            !containsJoins(join.GetLeftInput()) && !containsJoins(join.GetRightInput())) {
            return MakeIntrusive<TOpCBOTree>(input, input->Pos);
        }
    }

    return input;
}
}
}
