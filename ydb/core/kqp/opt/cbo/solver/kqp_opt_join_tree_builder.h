#pragma once

#include "kqp_opt_join_cut.h"
#include "properties/distribution.h"

namespace NKikimr::NKqp {

// Rebuild the winning cuts bottom-up after releasing the search memo.
// Exchange arguments must be literal ON keys. Prefer the selected edge
// when choosing among equivalent comparisons on the winning plan.
template <class TNodeSet>
std::shared_ptr<TJoinOptimizerNode> MaterializeJoinTree(
    const TJoinHypergraph<TNodeSet>& graph,
    const std::shared_ptr<TJoinOptimizerNodeInternal>& root,
    const TDistributionProperty* deferredDistribution = nullptr
) {
    struct TSubtree {
        TJoinPlan Plan;
        TNodeSet Relations;
    };

    auto build = [&](auto& self, const TJoinPlan& node) -> TSubtree {
        auto* join = dynamic_cast<TJoinOptimizerNodeInternal*>(node.get());
        if (!join) {
            // A leaf may itself be an already optimized subtree. All its
            // labels name one vertex of this graph.
            TNodeSet relations{};
            relations.set(graph.GetNodeId(node->Labels().front()));
            return {node, relations};
        }

        auto left = self(self, join->LeftArg);
        auto right = self(self, join->RightArg);
        TJoinCut cut(graph, left.Relations, right.Relations);
        if (deferredDistribution) {
            deferredDistribution->ChooseForFixedJoin(cut.AsGiven(), *join, left.Plan->Stats, right.Plan->Stats);
        }
        auto result = std::make_shared<TJoinOptimizerNode>(left.Plan, right.Plan, TVector<TJoinColumn>{}, TVector<TJoinColumn>{},
            join->JoinType, join->JoinAlgo, join->LeftAny, join->RightAny);
        result->Stats = std::move(join->Stats);
        result->StatsBeforeFilter = std::move(join->StatsBeforeFilter);

        const bool partitioned = TJoinExchange::IsPartitioned(join->JoinType, join->JoinAlgo);
        const auto exchange = join->Exchange.value_or(TJoinExchange{0, partitioned, partitioned});
        const auto& edge = cut.AsGiven().Edge(exchange.Edge);
        if (exchange.Left) {
            result->ShuffleLeftSideBy = edge.LeftJoinKeys;
        }
        if (exchange.Right) {
            result->ShuffleRightSideBy = edge.RightJoinKeys;
        }
        cut.ApplyConditions(*result, partitioned ? &edge : nullptr);
        return {std::move(result), left.Relations | right.Relations};
    };
    return std::static_pointer_cast<TJoinOptimizerNode>(build(build, root).Plan);
}

} // namespace NKikimr::NKqp
