#pragma once

#include "kqp_opt_join_hypergraph.h"
#include "kqp_opt_conflict_rules_collector.h"

#include <library/cpp/disjoint_sets/disjoint_sets.h>
#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <yql/essentials/utils/log/log.h>

#include <memory.h>

namespace NKikimr::NKqp {

// Start with the relations named in the predicate (SES). Keep an entire
// input if it isn't referenced, is marked ANY, or belongs to a fixed join.
// Then apply conflict rules and split the resulting TES along the original
// join. For (A LEFT JOIN B) INNER JOIN C ON B.k = C.k this gives AB -> C.
template <typename TNodeSet>
typename TJoinHypergraph<TNodeSet>::TEdge MakeHyperedge(
    TJoinHypergraph<TNodeSet>& graph,
    const std::shared_ptr<TJoinOptimizerNode>& joinNode,
    std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet>& subtreeNodes,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    TVector<TJoinPredicate> filters = {}
) {
    TNodeSet SES{};
    for (const auto& [lhs, rhs] : Zip(leftJoinKeys, rightJoinKeys)) {
        SES.set(graph.GetNodeId(lhs.RelName));
        SES.set(graph.GetNodeId(rhs.RelName));
    }
    for (const auto& predicate : filters) {
        for (const auto& name : predicate.Relations) {
            SES.set(graph.GetNodeId(name));
        }
    }

    auto conflictRulesCollector = TConflictRulesCollector<TNodeSet>(joinNode, subtreeNodes);
    auto conflictRules = conflictRulesCollector.CollectConflicts();

    bool isLHSReorderable = Overlaps(SES, subtreeNodes[joinNode->LeftArg])  && !joinNode->LeftAny;
    bool isRHSReorderable = Overlaps(SES, subtreeNodes[joinNode->RightArg]) && !joinNode->RightAny;

    if (!isLHSReorderable || !joinNode->IsReorderable) {
        SES |= subtreeNodes[joinNode->LeftArg];
    }

    if (!isRHSReorderable || !joinNode->IsReorderable) {
        SES |= subtreeNodes[joinNode->RightArg];
    }

    TNodeSet TES = ConvertConflictRulesIntoTES(SES, conflictRules);

    // Only the endpoints carry these conflicts into DPHyp. Any rules left
    // after closure are discarded here. Compare the separate applicability
    // check in Moerkotte, Fender and Eich (SIGMOD 2013), Section 6.1.
    TNodeSet left = TES & subtreeNodes[joinNode->LeftArg];
    TNodeSet right = TES & subtreeNodes[joinNode->RightArg];

    const auto kind = joinNode->LogicalJoinKind();
    const bool isCommutative = OperatorIsCommutative(kind) && joinNode->IsReorderable;

    typename TJoinHypergraph<TNodeSet>::TEdge edge(
        left, right,
        kind,
        joinNode->LeftAny, joinNode->RightAny,
        isCommutative,
        leftJoinKeys, rightJoinKeys, std::move(filters)
    );

    return edge;
}

template <typename TNodeSet>
void AddHyperedges(
    TJoinHypergraph<TNodeSet>& graph,
    const std::shared_ptr<TJoinOptimizerNode>& joinNode,
    std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet>& subtreeNodes,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys
) {
    // Outer, semi, anti and ANY joins decide which rows match using the
    // entire ON condition. Only ordinary inner conjuncts can move separately.
    const auto& filters = joinNode->JoinFilters;
    if (joinNode->LogicalJoinKind() != InnerJoin || joinNode->LeftAny || joinNode->RightAny || !joinNode->IsReorderable) {
        graph.AddEdge(MakeHyperedge(graph, joinNode, subtreeNodes, leftJoinKeys, rightJoinKeys, filters));
        return;
    }

    // In A.x = C.x AND B.y < C.y either AC or BC can go first. A predicate
    // on all three relations, e.g. A.x + B.y < C.y, needs its own hyperedge.
    for (const auto& predicate : filters) {
        auto edge = MakeHyperedge(graph, joinNode, subtreeNodes, {}, {}, {predicate});
        if (const auto& key = predicate.Key) {
            edge.LeftJoinKeys.push_back(key->Left);
            edge.RightJoinKeys.push_back(key->Right);
            edge.IsExpressionKey = true;
        }
        graph.AddEdge(std::move(edge));
    }

    // Group ordinary inner equalities by relation pair.
    if (leftJoinKeys.size() <= 1) {
        if (!leftJoinKeys.empty() || filters.empty()) {
            graph.AddEdge(MakeHyperedge(graph, joinNode, subtreeNodes, leftJoinKeys, rightJoinKeys));
        }
        return;
    }

    auto zip = Zip(leftJoinKeys, rightJoinKeys);

    using TJoinCondition = std::pair<TJoinColumn, TJoinColumn>;
    std::vector<TJoinCondition> joinConditions{zip.begin(), zip.end()};

    std::sort(joinConditions.begin(), joinConditions.end());

    auto isOneGroup = [](const TJoinCondition& lhs, const TJoinCondition& rhs) -> bool {
        return lhs.first.RelName == rhs.first.RelName
            && lhs.second.RelName == rhs.second.RelName;
    };

    for (ui32 i = 0; i < joinConditions.size(); ) {
        TVector<TJoinColumn> currentGroupLhsJoinKeys, currentGroupRhsJoinKeys;

        ui32 groupBegin = i;
        while (i < joinConditions.size() &&
               isOneGroup(joinConditions[groupBegin], joinConditions[i])) {

            const auto &[lhs, rhs] = joinConditions[i];

            currentGroupLhsJoinKeys.push_back(lhs);
            currentGroupRhsJoinKeys.push_back(rhs);
            ++ i;
        }

        graph.AddEdge(
            MakeHyperedge(graph, joinNode, subtreeNodes,
                          currentGroupLhsJoinKeys, currentGroupRhsJoinKeys));
    }
}

template<typename TNodeSet>
void MakeJoinHypergraphRec(
    TJoinHypergraph<TNodeSet>& graph,
    const std::shared_ptr<IBaseOptimizerNode>& joinTree,
    std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet>& subtreeNodes,
    TVector<typename TJoinHypergraph<TNodeSet>::TEdge>& crossJoins
) {
    if (joinTree->Kind == RelNodeType) {
        size_t nodeId = graph.AddNode(joinTree);
        TNodeSet node{};
        node[nodeId] = 1;
        subtreeNodes[joinTree] = node;
        return;
    }

    auto joinNode = std::static_pointer_cast<TJoinOptimizerNode>(joinTree);

    MakeJoinHypergraphRec(graph, joinNode->LeftArg, subtreeNodes, crossJoins);
    MakeJoinHypergraphRec(graph, joinNode->RightArg, subtreeNodes, crossJoins);

    subtreeNodes[joinTree] = subtreeNodes[joinNode->LeftArg] | subtreeNodes[joinNode->RightArg];

    if (joinNode->LogicalJoinKind() == Cross) {
        auto edge = MakeHyperedge(
            graph, joinNode, subtreeNodes,
            joinNode->LeftJoinKeys, joinNode->RightJoinKeys
        );

        crossJoins.emplace_back(std::move(edge));
        return;
    }

    AddHyperedges<TNodeSet>(graph, joinNode, subtreeNodes, joinNode->LeftJoinKeys, joinNode->RightJoinKeys);
}

// A hyperedge can merge two components once each endpoint lies in one
// component. For example, an explicit A CROSS JOIN B can enable AB -> C
// on the next pass. Keep only the cross joins that merged components.
template<typename TNodeSet>
void AddCrossJoins(TJoinHypergraph<TNodeSet>& graph,
                   TVector<typename TJoinHypergraph<TNodeSet>::TEdge>& crossJoins) {

    TDisjointSets connectedComponents(graph.GetNodes().size());

    // Return the common component ID or -1 if this endpoint spans several.
    auto getCommonComponent = [&connectedComponents](TNodeSet nodeSet) -> i32 {
        i32 previousComponent = -1;
        for (ui32 i = 0; i < nodeSet.size(); ++ i) {
            if (nodeSet[i]) {
                i32 component = connectedComponents.CanonicSetElement(i);
                if (previousComponent != -1 && previousComponent != component) {
                    return -1;
                }

                previousComponent = component;
            }
        }

        return previousComponent;
    };

    auto applyEdgeIfEnabled = [&](const typename TJoinHypergraph<TNodeSet>::TEdge& edge) {
        i32 componentLHS = getCommonComponent(edge.Left);
        if (componentLHS == -1) {
            return false;
        }

        i32 componentRHS = getCommonComponent(edge.Right);
        if (componentRHS == -1) {
            return false;
        }

        if (componentLHS == componentRHS) {
            return false;
        }

        connectedComponents.UnionSets(componentLHS, componentRHS);
        return true;
    };

    TVector<typename TJoinHypergraph<TNodeSet>::TEdge> enabledCrossJoins;

    std::vector<bool> isEdgeActive(graph.GetEdges().size(), false);
    bool hasChanged{};
    do {
        hasChanged = false;

        // Try predicate edges before cross joins on each pass.
        for (ui32 i = 0; i < graph.GetEdges().size(); ++ i) {
            if (isEdgeActive[i]) {
                continue;
            }

            auto& edge = graph.GetEdge(i);
            bool wasEdgeApplied = applyEdgeIfEnabled(edge);

            isEdgeActive[i] |= wasEdgeApplied;
            hasChanged |= wasEdgeApplied;
        }

        for (auto& edge : crossJoins) {
            bool wasEdgeApplied = applyEdgeIfEnabled(edge);
            if (wasEdgeApplied) {
                enabledCrossJoins.push_back(edge);
            }

            hasChanged |= wasEdgeApplied;
        }
    } while (hasChanged);

    Y_ENSURE(connectedComponents.SetCount() == 1);

    for (auto& edge : enabledCrossJoins) {
        graph.AddEdge(edge);
    }
}

// Build predicate edges bottom-up, infer equalities, then connect remaining
// components with cross joins from the input tree. Apply join order hints
// last so they also constrain inferred edges.
template <typename TNodeSet>
TJoinHypergraph<TNodeSet> MakeJoinHypergraph(
    const std::shared_ptr<IBaseOptimizerNode>& joinTree,
    const TOptimizerHints& hints = {},
    bool logGraph = true
) {
    TJoinHypergraph<TNodeSet> graph{};

    auto logHypergraph = [&graph, logGraph](const char* name) {
        if (logGraph && NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
            YQL_CLOG(TRACE, CoreDq) << name << ": ";
            YQL_CLOG(TRACE, CoreDq) << graph.String();
        }
    };

    std::unordered_map<std::shared_ptr<IBaseOptimizerNode>, TNodeSet> subtreeNodes{};
    TVector<typename TJoinHypergraph<TNodeSet>::TEdge> crossJoins;
    MakeJoinHypergraphRec(graph, joinTree, subtreeNodes, crossJoins);
    logHypergraph("Hypergraph build");

    TTransitiveClosureConstructor transitiveClosure(graph);
    transitiveClosure.Construct();
    logHypergraph("Hypergraph after transitive closure");

    AddCrossJoins(graph, crossJoins);
    logHypergraph("Hypergraph after cross joins");

    if (!hints.JoinOrderHints->Hints.empty()) {
        TJoinOrderHintsApplier joinHints(graph);
        joinHints.Apply(*hints.JoinOrderHints);
        logHypergraph("Hypergraph after hints");
    }

    return graph;
}

} // namespace NKikimr::NKqp
