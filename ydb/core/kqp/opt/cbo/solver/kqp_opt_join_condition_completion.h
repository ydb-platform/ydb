#pragma once

#include "kqp_opt_join_cut.h"

namespace NKikimr::NKqp {

// Search costs the full cut, but each candidate borrows only the primary
// edge's keys. Reconstruct the same cuts bottom-up on the winning tree to
// attach all ON keys and residual filters, including equalities counted
// only once for estimation. The chosen shuffle keys stay independent.
// For example, a join can test both x and y while partitioning on x alone.
template <class TNodeSet>
TNodeSet AddMissingConditions(TJoinHypergraph<TNodeSet>& graph, const std::shared_ptr<IBaseOptimizerNode>& node) {
    if (node->Kind != EOptimizerNodeKind::JoinNodeType) {
        return graph.GetNodesByRelNames(node->Labels());
    }
    auto& join = static_cast<TJoinOptimizerNode&>(*node);
    const auto left = AddMissingConditions(graph, join.LeftArg);
    const auto right = AddMissingConditions(graph, join.RightArg);
    TJoinCut cut(graph, left, right);
    Y_ENSURE(cut.Forward && cut.Edges.front()->JoinKind == join.JoinType &&
        cut.Edges.front()->LeftAny == join.LeftAny && cut.Edges.front()->RightAny == join.RightAny,
        "Cannot place join conditions in the selected tree");

    for (const auto* edge : cut.Edges) {
        for (const auto& [l, r] : Zip(edge->LeftJoinKeys, edge->RightJoinKeys)) {
            if (!ContainsCondition(Zip(join.LeftJoinKeys, join.RightJoinKeys), l, r)) {
                join.LeftJoinKeys.push_back(l);
                join.RightJoinKeys.push_back(r);
            }
        }
    }
    join.PostJoinConditions = std::move(cut.Filters);
    return left | right;
}

} // namespace NKikimr::NKqp
