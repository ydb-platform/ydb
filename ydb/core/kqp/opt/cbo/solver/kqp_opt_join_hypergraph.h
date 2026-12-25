#pragma once

#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/string/builder.h>

#include "bitset.h"


#include "kqp_opt_join_tree_node.h"

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <library/cpp/iterator/zip.h>
#include <library/cpp/disjoint_sets/disjoint_sets.h>
#include <ydb/core/kqp/opt/cbo/cbo_interesting_orderings.h>
#include <yql/essentials/utils/log/log.h>


namespace NKikimr::NKqp {

// Each vertex represents a relation. An edge connects two sets of vertices.
// MakeHyperedge splits the total eligibility set (TES) between the endpoints.
// AB -> C can bridge a cut only if A and B are on one side and C is on
// the other. The predicate itself may mention only B and C. See Section 5.7
// of Moerkotte and Neumann, "Dynamic Programming Strikes Back".
//
// DPHyp can discover the edge from either side. Each edge has a reversed
// copy for traversal, even when only the original join order is legal.
template <typename TNodeSet>
class TJoinHypergraph {
public:
    struct TEdge {
        TEdge(
            const TNodeSet& left,
            const TNodeSet& right,
            EJoinKind joinKind,
            bool leftAny,
            bool rightAny,
            bool isCommutative,
            const TVector<TJoinColumn>& leftJoinKeys,
            const TVector<TJoinColumn>& rightJoinKeys,
            TVector<TJoinPredicate> predicates = {}
        )
            : Left(left)
            , Right(right)
            , JoinKind(joinKind)
            , LeftAny(leftAny)
            , RightAny(rightAny)
            , IsCommutative(isCommutative)
            , LeftJoinKeys(leftJoinKeys)
            , RightJoinKeys(rightJoinKeys)
            , Predicates(std::move(predicates))
            , IsReversed(false)
        {
            Y_ENSURE(LeftJoinKeys.size() == RightJoinKeys.size());
        }

        inline bool IsSimple() const {
            return HasSingleBit(Left) && HasSingleBit(Right);
        }

        bool Bridges(const TNodeSet& lhs, const TNodeSet& rhs) const {
            return
                IsSubset(Left,  lhs) && !Overlaps(Left,  rhs) &&
                IsSubset(Right, rhs) && !Overlaps(Right, lhs);
        }

        TNodeSet Left;
        TNodeSet Right;
        EJoinKind JoinKind;
        bool LeftAny, RightAny;
        bool IsCommutative;
        TVector<TJoinColumn> LeftJoinKeys;
        TVector<TJoinColumn> RightJoinKeys;
        TVector<TJoinPredicate> Predicates;
        // On a dedicated expression edge the key and predicate are two
        // ways to test the same equality. On other edges both are required.
        bool IsExpressionKey = false;

        // A theta join connects two subgraphs like an INNER join. Without
        // an equality the executor tests the Cartesian product.
        EJoinKind ExecutionKind() const {
            return JoinKind == InnerJoin && LeftJoinKeys.empty() ? Cross : JoinKind;
        }

        // Ordering IDs describe possible exchanges. FDs describe the
        // equalities that can make those partitions reusable after a join.
        TOrderingsStateMachine::TFDSet FDs;
        std::int64_t LeftJoinKeysShuffleOrderingIdx = TJoinOptimizerNodeInternal::NoOrdering;
        std::int64_t RightJoinKeysShuffleOrderingIdx = TJoinOptimizerNodeInternal::NoOrdering;

        // For a noncommutative edge only the forward copy can supply the join.
        bool IsReversed;
        int64_t ReversedEdgeId = -1;

        TEdge CreateReversed(int64_t reversedEdgeId) const {
            auto reversedEdge = *this;
            std::swap(reversedEdge.Left, reversedEdge.Right);
            std::swap(reversedEdge.LeftAny, reversedEdge.RightAny);
            std::swap(reversedEdge.LeftJoinKeys, reversedEdge.RightJoinKeys);
            std::swap(reversedEdge.LeftJoinKeysShuffleOrderingIdx, reversedEdge.RightJoinKeysShuffleOrderingIdx);
            reversedEdge.IsReversed = true;
            reversedEdge.ReversedEdgeId = reversedEdgeId;
            return reversedEdge;
        }
    };

    struct TNode {
        TNodeSet SimpleNeighborhood;
        TVector<size_t> ComplexEdgesId;
        std::shared_ptr<IBaseOptimizerNode> RelationOptimizerNode;
    };

public:
    TVector<TString> getNodeNamesById() {
        TVector<TString> relNameByNodeId(Nodes_.size());
        for (const auto& [name, idx]: NodeIdByRelationName_) {
            relNameByNodeId[idx] = name;
        }

        return relNameByNodeId;
    }

    /* For debug purposes */
    TString String() {
        TString res;

        TVector<TString> relNameByNodeId(Nodes_.size());
        res.append("Nodes: ").append("\n");
        for (const auto& [name, idx]: NodeIdByRelationName_) {
            relNameByNodeId[idx] = name;
        }

        for (size_t idx = 0; idx < relNameByNodeId.size(); ++idx) {
            res.append(Sprintf("%ld: %s\n", idx, relNameByNodeId[idx].c_str()));
        }

        res.append(Sprintf("Edges(%ld): ", Edges_.size())).append("\n");

        auto edgeSideToString =
            [&relNameByNodeId](const TNodeSet& edgeSide) {
                TString res;
                res.append("{");

                for (size_t i = 0; i < edgeSide.size(); ++i) {
                    if (edgeSide[i]) {
                        res.append(relNameByNodeId[i]).append(", ");
                    }
                }

                if (res != "{") {
                    res.pop_back();
                    res.pop_back();
                }

                res.append("}");

                return res;
            };

        for (const auto& edge: Edges_) {
            TVector<TString> conds;
            for (const auto& [lhsCond, rhsCond]: Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
                TString cond = Sprintf(
                    "%s.%s = %s.%s",
                    lhsCond.RelName.c_str(), lhsCond.AttributeName.c_str(), rhsCond.RelName.c_str(), rhsCond.AttributeName.c_str()
                );

                conds.push_back(std::move(cond));
            }
            for (const auto& predicate : edge.Predicates) {
                conds.push_back(Sprintf(edge.IsExpressionKey ? "fallback #%u" : "filter #%u", predicate.Id));
            }

            res
                .append(edgeSideToString(edge.Left))
                .append(" -> ")
                .append(edgeSideToString(edge.Right))
                .append("\t").append(JoinSeq(", ", conds))
                .append("\n");
        }

        return res;
    }

    /* Add node to the hypergraph and returns its id */
    size_t AddNode(const std::shared_ptr<IBaseOptimizerNode>& relationNode) {
        Y_ASSERT(relationNode->Labels().size() >= 1);

        size_t nodeId = Nodes_.size();
        for (auto label : relationNode->Labels()) {
            NodeIdByRelationName_.insert({label, nodeId});
        }

        Nodes_.push_back({});
        Nodes_.back().RelationOptimizerNode = relationNode;

        return nodeId;
    }

    /* Adds an edge, and its reversed version. */
    void AddEdge(TEdge edge) {
        size_t edgeId = Edges_.size();
        size_t reversedEdgeId = edgeId + 1;
        edge.ReversedEdgeId = reversedEdgeId;

        AddEdgeImpl(edge);

        TEdge reversedEdge = edge.CreateReversed(edgeId);
        AddEdgeImpl(reversedEdge);
    }

    TNodeSet GetNodesByRelNames(const TVector<TString>& relationNames) {
        TNodeSet nodeSet{};

        for (const auto& relationName: relationNames) {
            nodeSet[NodeIdByRelationName_[relationName]] = 1;
        }

        return nodeSet;
    }


    TEdge& GetEdge(size_t edgeId) {
        Y_ASSERT(edgeId < Edges_.size());
        return Edges_[edgeId];
    }

    TVector<TEdge> GetSimpleEdges() {
        TVector<TEdge> simpleEdges;
        simpleEdges.reserve(Edges_.size());

        for (const auto& edge: Edges_) {
            if (edge.IsSimple()) {
                simpleEdges.push_back(edge);
            }
        }

        return simpleEdges;
    }

    bool HasLabels(const TVector<TString>& labels) const  {
        for (const auto& label: labels) {
            if (!NodeIdByRelationName_.contains(label)) {
                return false;
            }
        }

        return true;
    }

    inline const TVector<TNode>& GetNodes() const {
        return Nodes_;
    }

    size_t GetNodeId(const TString& relation) const {
        return NodeIdByRelationName_.at(relation);
    }

    const TVector<TEdge>& GetEdges() const {
        return Edges_;
    }

    inline TVector<TEdge>& GetEdges() {
        return Edges_;
    }

    /* Find any edge between lhs and rhs. (It can skip conditions and generate invalid plan in case of cycles) */
    const TEdge* FindEdgeBetween(const TNodeSet& lhs, const TNodeSet& rhs) const {
        for (const auto& edge: Edges_) {
            if (edge.Bridges(lhs, rhs)) {
                return &edge;
            }
        }

        return nullptr;
    }

    /*
     * This functions returns all conditions without redundancy between lhs and rhs
     * Many conditions can cause in a graph with cycles, but transitive closure conditions in one eq. class
     * will be redudant, so we consider only one of condition from eq. class.
     */
    void FindAllConditionsBetween(
        const TNodeSet& lhs,
        const TNodeSet& rhs,
        TVector<TJoinColumn>& resLeftJoinKeys,
        TVector<TJoinColumn>& resRightJoinKeys
    ) {
        for (const auto& edge: Edges_) {
            if (edge.Bridges(lhs, rhs)) {
                for (const auto& [lhsEdgeCond, rhsEdgeCond]: Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
                    bool hasSameEquivClass = false;
                    for (const auto& lhsResJoinKey: resLeftJoinKeys) {
                        if (lhsEdgeCond.EquivalenceClass.has_value() && lhsEdgeCond.EquivalenceClass == lhsResJoinKey.EquivalenceClass || lhsEdgeCond == lhsResJoinKey) {
                            hasSameEquivClass = true; break;
                        }
                    }

                    if (!hasSameEquivClass) {
                        resLeftJoinKeys.push_back(lhsEdgeCond);
                        resRightJoinKeys.push_back(rhsEdgeCond);
                    }
                }
            }
        }
    }

    /*
     * Updates the left and right node sets of an existing edge in the hypergraph saving its invariants.
     *
     * This method is typically used during join optimization when we need to expand
     * the scope of a join edge to include additional nodes (e.g., when applying
     * join hints or reordering operations).
     */
    void UpdateEdgeSides(size_t idx, TNodeSet newLeft, TNodeSet newRight) {
        auto& edge = Edges_[idx];

        Y_ENSURE(IsSubset(edge.Left, newLeft) && IsSubset(edge.Right, newRight), "Hint violates the join order restriction!");

        if (edge.IsSimple() && !(HasSingleBit(newLeft) && HasSingleBit(newRight))) {
            size_t lhsNodeIdx = GetLowestSetBit(edge.Left);
            Nodes_[lhsNodeIdx].SimpleNeighborhood &= ~edge.Right;
            Nodes_[lhsNodeIdx].ComplexEdgesId.push_back(idx);
        }
        edge.Left = newLeft;
        edge.Right = newRight;
    }

private:
    /* Attach edges to nodes */
    void AddEdgeImpl(TEdge edge) {
        Edges_.push_back(edge);

        if (edge.IsSimple()) {
            Nodes_[GetLowestSetBit(edge.Left)].SimpleNeighborhood |= edge.Right;
            return;
        }

        auto setBitsIt = TSetBitsIt(edge.Left);
        while (setBitsIt.HasNext()) {
            Nodes_[setBitsIt.Next()].ComplexEdgesId.push_back(Edges_.size() - 1);
        }
    }

private:
    THashMap<TString, size_t> NodeIdByRelationName_;

    TVector<TNode> Nodes_;
    TVector<TEdge> Edges_;
};

// Encode a hint by fixing the direction of each hinted join and widening
// its endpoints. On A-B-C-D, JoinOrder((A B) C) turns B-C into AB -> C.
// The external edge C-D then needs all of ABC on the C side.
template <typename TNodeSet>
class TJoinOrderHintsApplier {
public:
    TJoinOrderHintsApplier(TJoinHypergraph<TNodeSet>& graph)
        : Graph_(graph)
    {}

    void Apply(TJoinOrderHints& hints) {
        for (auto& hint: hints.Hints) {
            if (!Graph_.HasLabels(hint.Tree->Labels())) {
                continue;
            }

            auto labels = ApplyHintsToSubgraph(hint.Tree);
            auto nodes = Graph_.GetNodesByRelNames(labels);

            for (size_t i = 0; i < Graph_.GetEdges().size(); ++i) {
                TNodeSet newLeft = Graph_.GetEdge(i).Left;
                if (IsSubset(Graph_.GetEdge(i).Left, nodes) && !Overlaps(Graph_.GetEdge(i).Right, nodes)) {
                    newLeft |= nodes;
                }

                TNodeSet newRight = Graph_.GetEdge(i).Right;
                if (IsSubset(Graph_.GetEdge(i).Right, nodes) && !Overlaps(Graph_.GetEdge(i).Left, nodes)) {
                    newRight |= nodes;
                }

                Graph_.UpdateEdgeSides(i, newLeft, newRight);
            }

            hint.Applied = true;
        }
    }

private:
    TVector<TString> ApplyHintsToSubgraph(const std::shared_ptr<TJoinOrderHints::ITreeNode>& node) {
        if (node->IsJoin()) {
            auto join = std::static_pointer_cast<TJoinOrderHints::TJoinNode>(node);
            TVector<TString> lhsLabels = ApplyHintsToSubgraph(join->Lhs);
            TVector<TString> rhsLabels = ApplyHintsToSubgraph(join->Rhs);

            // Report the exact split that would need a new cross join or
            // reverse a noncommutative operator.
            auto describeHintedPart = [&]() {
                return Sprintf(
                    "({{%s}} {{%s}})",
                    JoinSeq(", ", lhsLabels).c_str(),
                    JoinSeq(", ", rhsLabels).c_str()
                );
            };

            auto lhs = Graph_.GetNodesByRelNames(lhsLabels);
            auto rhs = Graph_.GetNodesByRelNames(rhsLabels);

            TVector<size_t> bridgingEdgeIdxs;
            const auto& edges = Graph_.GetEdges();
            for (size_t i = 0; i < edges.size(); ++i) {
                if (!edges[i].Bridges(lhs, rhs)) {
                    continue;
                }

                if (!edges[i].IsCommutative && edges[i].IsReversed) {
                    Y_ENSURE(false,
                        Sprintf("Hinted join %s breaks semantics by contradicting"
                                " non-commutative join of the opposite direction"
                                " - hint will be ignored", describeHintedPart().c_str())
                    );
                    continue;
                }

                bridgingEdgeIdxs.push_back(i);
            }

            if (bridgingEdgeIdxs.empty()) {
                Y_ENSURE(false,
                    Sprintf("Hinted join %s does not exist - hint will be ignored",
                            describeHintedPart().c_str())
                );
            }

            for (size_t edgeIdx : bridgingEdgeIdxs) {
                auto& edge = Graph_.GetEdge(edgeIdx);
                size_t revEdgeIdx = edge.ReversedEdgeId;
                auto& revEdge = Graph_.GetEdge(revEdgeIdx);

                edge.IsReversed = false;
                revEdge.IsReversed = true;

                // Keep both copies for traversal and permit only the hinted order.
                edge.IsCommutative = revEdge.IsCommutative = false;

                Graph_.UpdateEdgeSides(edgeIdx, lhs, rhs);
                Graph_.UpdateEdgeSides(revEdgeIdx, rhs, lhs);
            }

            TVector<TString> joinLabels = std::move(lhsLabels);
            joinLabels.insert(
                joinLabels.end(),
                std::make_move_iterator(rhsLabels.begin()),
                std::make_move_iterator(rhsLabels.end())
            );
            return joinLabels;
        }

        auto relation = std::static_pointer_cast<TJoinOrderHints::TRelationNode>(node);
        return {relation->Label};
    }

private:
    TJoinHypergraph<TNodeSet>& Graph_;
};

// Build equivalence classes of columns using ordinary equalities between
// matching key types on simple inner edges without ANY. For A.x = B.y
// and B.y = C.z, infer A.x = C.z so DPHyp can join A and C first.
// TJoinKeys uses the class IDs to count equivalent keys once in the estimate.
template <typename TNodeSet>
class TTransitiveClosureConstructor {
private:
    using THyperedge = typename TJoinHypergraph<TNodeSet>::TEdge;

public:
    TTransitiveClosureConstructor(TJoinHypergraph<TNodeSet>& graph)
        : Graph_(graph)
    {}

    void Construct() {
        auto edges = Graph_.GetEdges();

        EraseIf(
            edges,
            [](const THyperedge& edge) {
                return edge.IsReversed || !edge.IsSimple() || edge.JoinKind != InnerJoin || edge.LeftAny || edge.RightAny ||
                    !edge.Predicates.empty();
            }
        );

        ConstructImpl(edges);
    }

private:
    void ConstructImpl(const TVector<THyperedge>& edges) {
        std::vector<TJoinColumn> joinCondById;
        for (const auto& edge: edges) {
            for (const auto& [lhs, rhs]: Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
                if (IsEqualNullsKey(lhs, rhs)) {
                    continue;
                }
                joinCondById.push_back(lhs);
                joinCondById.push_back(rhs);
            }
        }
        std::sort(joinCondById.begin(), joinCondById.end());
        joinCondById.erase(std::unique(joinCondById.begin(), joinCondById.end()), joinCondById.end());

        THashMap<TJoinColumn, size_t, TJoinColumn::THashFunction> idByJoinCond;
        for (size_t i = 0; i < joinCondById.size(); ++i) {
            idByJoinCond[joinCondById[i]] = i;
        }

        TDisjointSets connectedComponents(joinCondById.size());
        for (const auto& edge: edges) {
            const auto& left = Relation(edge.Left);
            const auto& right = Relation(edge.Right);
            for (const auto& [lhs, rhs]: Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
                if (IsEqualNullsKey(lhs, rhs) || !HaveSameKeyType(left, lhs, right, rhs)) {
                    continue;
                }
                connectedComponents.UnionSets(idByJoinCond[lhs], idByJoinCond[rhs]);
            }
        }

        for (auto& edge: Graph_.GetEdges()) {
            for (auto& lhs : edge.LeftJoinKeys) {
                if (idByJoinCond.contains(lhs)) {
                    lhs.EquivalenceClass = connectedComponents.CanonicSetElement(idByJoinCond[lhs]);
                }
            }

            for (auto& rhs : edge.RightJoinKeys) {
                if (idByJoinCond.contains(rhs)) {
                    rhs.EquivalenceClass = connectedComponents.CanonicSetElement(idByJoinCond[rhs]);
                }
            }
        }

        for (size_t i = 0; i < joinCondById.size(); ++i) {
            joinCondById[i].EquivalenceClass = connectedComponents.CanonicSetElement(i);
        }

        for (size_t i = 0; i < joinCondById.size(); ++i) {
            for (size_t j = 0; j < i; ++j) {
                if (joinCondById[i].EquivalenceClass == joinCondById[j].EquivalenceClass && joinCondById[i].RelName != joinCondById[j].RelName) {
                    auto iNode = Graph_.GetNodesByRelNames({joinCondById[i].RelName});
                    auto jNode = Graph_.GetNodesByRelNames({joinCondById[j].RelName});

                    // A scalar predicate may connect the same pair first.
                    // Extend only the ordinary equality edge, wherever it is.
                    auto& all = Graph_.GetEdges();
                    auto existing = std::find_if(all.begin(), all.end(), [&](const auto& edge) {
                        return edge.Bridges(iNode, jNode) && edge.Predicates.empty() &&
                            edge.JoinKind == InnerJoin && !edge.LeftAny && !edge.RightAny;
                    });
                    if (existing != all.end()) {
                        auto contains = [](auto& conditions, TJoinColumn& condition) {
                            return std::find(conditions.begin(), conditions.end(), condition) != conditions.end();
                        };

                        THyperedge& edge = *existing;
                        THyperedge& revEdge = Graph_.GetEdge(edge.ReversedEdgeId);

                        if (!contains(edge.LeftJoinKeys, joinCondById[i]) ||
                            !contains(edge.RightJoinKeys, joinCondById[j])) {

                            edge.LeftJoinKeys.push_back(joinCondById[i]);
                            edge.RightJoinKeys.push_back(joinCondById[j]);

                            revEdge.LeftJoinKeys.push_back(joinCondById[j]);
                            revEdge.RightJoinKeys.push_back(joinCondById[i]);
                        }

                        Y_ENSURE(edge.LeftJoinKeys.size() == edge.RightJoinKeys.size());
                        Y_ENSURE(revEdge.LeftJoinKeys.size() == revEdge.RightJoinKeys.size());

                        Y_ENSURE(edge.LeftJoinKeys.size() == revEdge.RightJoinKeys.size());
                        continue;
                    }

                    Graph_.AddEdge(THyperedge(iNode, jNode, InnerJoin, false, false, true, {joinCondById[i]}, {joinCondById[j]}));
                }
            }
        }
    }

private:
    const TRelOptimizerNode& Relation(const TNodeSet& side) const {
        return static_cast<const TRelOptimizerNode&>(*Graph_.GetNodes()[GetLowestSetBit(side)].RelationOptimizerNode);
    }

    TJoinHypergraph<TNodeSet>& Graph_;
};


// Resolve each edge's shuffle keys and equivalences once. During search
// the distribution rules can use ordering IDs and FD sets directly.
template <typename TNodeSet>
class TOrderingStatesAssigner {
public:
    TOrderingStatesAssigner(
        TJoinHypergraph<TNodeSet>& graph,
        TTableAliasMap* tableAliases
    )
        : Graph_(graph)
        , TableAliases_(tableAliases)
    {}

    void Assign(TOrderingsStateMachine& fsm) {
        auto& edges = Graph_.GetEdges();
        auto& fdStorage = fsm.FDStorage;

        for (auto& e: edges) {
            if (e.LeftJoinKeys.empty()) {
                continue;
            }

            e.LeftJoinKeysShuffleOrderingIdx =
                fdStorage.FindInterestingOrderingIdx(e.LeftJoinKeys, TOrdering::EShuffle, TableAliases_);

            e.RightJoinKeysShuffleOrderingIdx =
                fdStorage.FindInterestingOrderingIdx(e.RightJoinKeys, TOrdering::EShuffle, TableAliases_);

            for (const auto& [lhs, rhs]: Zip(e.LeftJoinKeys, e.RightJoinKeys)) {
                auto fdIdx = fdStorage.FindFDIdx(lhs, rhs, TFunctionalDependency::EEquivalence, TableAliases_);
                auto fdIdxRev = fdStorage.FindFDIdx(rhs, lhs, TFunctionalDependency::EEquivalence, TableAliases_);
                e.FDs |= fsm.GetFDSet(fdIdx);
                e.FDs |= fsm.GetFDSet(fdIdxRev);
            }
        }
    }

private:
    TJoinHypergraph<TNodeSet>& Graph_;
    TTableAliasMap* TableAliases_;
};

} // namespace NKikimr::NKqp
