#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>

namespace NKikimr::NKqp {

bool TFuseColumnReadRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Source &&
        CastOperator<TOpRead>(input)->GetTableStorageType() == NYql::EStorageType::ColumnStorage;
}

bool TFuseColumnReadRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext&, TPlanProps& props) {
    if (!QuickMatch(input) || input->Parents.size() != 1) {
        return false;
    }

    const auto [consumer, index] = input->Parents.front();
    const auto* edge = props.GetStageInputEdge(*consumer, index);
    if (!edge || !props.StageGraph.TryFuseColumnRead(*edge)) {
        return false;
    }

    input->Props.StageId = consumer->Props.StageId;
    consumer->Props.StageInputEdges[index].reset();
    return true;
}

} // namespace NKikimr::NKqp
