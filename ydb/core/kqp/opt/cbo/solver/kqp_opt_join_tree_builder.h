#pragma once

#include "kqp_opt_join_cut.h"
#include "properties/distribution.h"

namespace NKikimr::NKqp {

// Search prices the whole cut but saves only the primary edge on each
// candidate. Rebuild the winning cuts once, bottom-up, after releasing the
// memo. Choose any deferred exchanges before adding the remaining ON keys.
template <class TNodeSet>
std::shared_ptr<TJoinOptimizerNode> MaterializeJoinTree(
    const TJoinHypergraph<TNodeSet>& graph,
    const std::shared_ptr<TJoinOptimizerNodeInternal>& root,
    const TFDStorage* orderings = nullptr,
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
            Y_ASSERT(cut.Forward);
            deferredDistribution->ChooseForFixedJoin(cut.Orient(false), *join, left.Plan->Stats, right.Plan->Stats);
        }
        auto result = join->Materialize(left.Plan, right.Plan, orderings);
        cut.AddMissingConditions(*result);
        return {std::move(result), left.Relations | right.Relations};
    };
    return std::static_pointer_cast<TJoinOptimizerNode>(build(build, root).Plan);
}

} // namespace NKikimr::NKqp
