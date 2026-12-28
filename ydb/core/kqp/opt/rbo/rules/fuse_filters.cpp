#include "kqp_rules_include.h"

namespace NKikimr {
namespace NKqp {

bool TFuseFiltersRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Filter &&
        input->GetChildren().front()->Kind == EOperator::Filter;
}

TIntrusivePtr<IOperator> TFuseFiltersRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {
    Y_UNUSED(ctx);
    Y_UNUSED(props);
    if (!QuickMatch(input)) {
        return input;
    }

    auto topFilter = CastOperator<TOpFilter>(input);
    auto bottomFilter = CastOperator<TOpFilter>(topFilter->GetInput());

    auto conjunctions = topFilter->GetFilterExpression().SplitConjunct();
    auto bottomConjunctions = bottomFilter->GetFilterExpression().SplitConjunct();

    conjunctions.insert(conjunctions.end(), bottomConjunctions.begin(), bottomConjunctions.end());

    return MakeIntrusive<TOpFilter>(bottomFilter->GetInput(), topFilter->Pos, topFilter->Props,
                                    MakeConjunction(conjunctions), topFilter->PartiallyPushedDown);
}
}
}
