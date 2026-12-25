#include "kqp_rules_include.h"
#include "kqp_cbo_trees.h"

namespace NKikimr {
namespace NKqp {

bool TBuildInitialCBOTreeRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join;
}

/**
 * Initially we build CBO only for joins that don't have other joins or CBO trees as arguments
 * There could be an intermediate filter in between, we also check that
 */
TIntrusivePtr<IOperator> TBuildInitialCBOTreeRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {
    Y_UNUSED(props);

    // Unsupported joins form a boundary. A parent can still use the whole
    // subtree as a leaf and reorder the joins above it.
    auto containsJoins = [&ctx](const TIntrusivePtr<IOperator>& op) {
        TIntrusivePtr<IOperator> maybeJoin = op;
        if (op->Kind == EOperator::Filter) {
            maybeJoin = CastOperator<TOpFilter>(op)->GetInput();
        }
        return (maybeJoin->Kind == EOperator::Join && CanIncludeInCBOTree(CastOperator<TOpJoin>(*maybeJoin), ctx.UdfDeterminism)) ||
            maybeJoin->Kind == EOperator::CBOTree;
    };

    if (input->Kind == EOperator::Join) {
        auto join = CastOperator<TOpJoin>(input);
        if (CanIncludeInCBOTree(*join, ctx.UdfDeterminism) && !containsJoins(join->GetLeftInput()) && !containsJoins(join->GetRightInput())) {
            return MakeIntrusive<TOpCBOTree>(input, input->Pos);
        }
    }

    return input;
}
}
}
