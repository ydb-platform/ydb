#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

bool TFuseColumnReadRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Source &&
        CastOperator<TOpRead>(input)->GetTableStorageType() == NYql::EStorageType::ColumnStorage;
}

bool TFuseColumnReadRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!QuickMatch(input) || input->Parents.size() != 1) {
        return false;
    }

    const auto [consumer, index] = input->Parents.front();
    if (consumer->Kind == EOperator::Join && consumer->Props.UseBlockHashJoin.value_or(false)) {
        // The scheduler needs a separate build stage to release the probe on
        // task completion. Keep the Map edge so the scan still supplies the partitioning.
        const ui32 buildIndex = consumer->Props.JoinAlgo == EJoinAlgoType::ReverseBlockJoin ? 0 : 1;
        const auto& config = *ctx.KqpCtx.Config;
        const auto mode = config.EnablePartialQueryExecution.Get().GetOrElse(config.GetEnablePartialQueryExecution());
        if (index == buildIndex && mode != NKqpProto::TPartialQueryExecution::DEFAULT) {
            return false;
        }
    }

    const auto* edge = props.GetStageInputEdge(*consumer, index);
    if (!edge || !props.StageGraph.TryFuseColumnRead(*edge)) {
        return false;
    }

    input->Props.StageId = consumer->Props.StageId;
    consumer->Props.StageInputEdges[index].reset();
    return true;
}

} // namespace NKikimr::NKqp
