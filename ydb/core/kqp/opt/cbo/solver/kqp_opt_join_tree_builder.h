#pragma once

#include "kqp_opt_join_cut.h"
#include "kqp_opt_join_keys.h"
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
        TJoinKeys::TEqualities Equalities;
    };

    auto build = [&](auto& self, const TJoinPlan& node) -> TSubtree {
        auto* join = dynamic_cast<TJoinOptimizerNodeInternal*>(node.get());
        if (!join) {
            // A leaf may itself be an already optimized subtree. All its
            // labels name one vertex of this graph.
            TNodeSet relations{};
            relations.set(graph.GetNodeId(node->Labels().front()));
            return {node, relations, {}};
        }

        auto left = self(self, join->LeftArg);
        auto right = self(self, join->RightArg);
        TJoinCut cut(graph, left.Relations, right.Relations);
        const auto inputs = cut.AsGiven();
        const auto& op = inputs.PrimaryEdge();
        Y_ENSURE(op.JoinKind == join->JoinType && op.LeftAny == join->LeftAny && op.RightAny == join->RightAny,
            "Cannot place join conditions on the selected operator");

        if (deferredDistribution) {
            deferredDistribution->ChooseForFixedJoin(inputs, *join, left.Plan->Stats, right.Plan->Stats);
        }
        const bool partitioned = TJoinExchange::IsPartitioned(op, join->JoinAlgo);
        const auto exchange = join->Exchange.value_or(TJoinExchange{0, partitioned, partitioned});
        const auto required = partitioned ? std::optional{exchange.Edge} : std::nullopt;
        const TJoinKeys keys(inputs, left.Equalities, right.Equalities, required);
        auto result = std::make_shared<TJoinOptimizerNode>(left.Plan, right.Plan,
            TVector<TJoinColumn>(keys.Left.begin(), keys.Left.end()),
            TVector<TJoinColumn>(keys.Right.begin(), keys.Right.end()),
            op.JoinKind, join->JoinAlgo, op.LeftAny, op.RightAny);
        result->Stats = std::move(join->Stats);
        result->StatsBeforeFilter = std::move(join->StatsBeforeFilter);

        const auto& edge = inputs.Edge(exchange.Edge);
        if (exchange.Left) {
            result->ShuffleLeftSideBy = edge.LeftJoinKeys;
        }
        if (exchange.Right) {
            result->ShuffleRightSideBy = edge.RightJoinKeys;
        }
        result->PostJoinConditions.assign(keys.Filters.begin(), keys.Filters.end());
        for (const auto* predicate : cut.JoinFilters()) {
            result->JoinFilters.push_back(*predicate);
        }
        for (const auto* predicate : cut.PostJoinFilters()) {
            result->PostJoinFilters.push_back(*predicate);
        }
        return {std::move(result), left.Relations | right.Relations, keys.SaveEqualities()};
    };
    return std::static_pointer_cast<TJoinOptimizerNode>(build(build, root).Plan);
}

} // namespace NKikimr::NKqp
