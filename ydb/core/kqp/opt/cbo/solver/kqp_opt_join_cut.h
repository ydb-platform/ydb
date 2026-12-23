#pragma once

#include "kqp_opt_join_hypergraph.h"
#include "kqp_opt_predicate_selectivity.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

namespace NKikimr::NKqp {

inline bool ContainsCondition(const auto& conditions, const TJoinColumn& left, const TJoinColumn& right) {
    for (const auto& [a, b] : conditions) {
        if (a == left && b == right && IsEqualNullsKey(a, b) == IsEqualNullsKey(left, right)) {
            return true;
        }
    }
    return false;
}

// An edge becomes due at the lowest join containing its entire eligibility
// set. Only edges that actually bridge the two inputs can supply join keys.
// For example, AB -> C is due at AC | B, but can only be a filter there.
template <class TNodeSet>
struct TJoinCut {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;

    const TNodeSet& Left;
    const TNodeSet& Right;
    const TVector<TEdge>& All;
    TStackVec<const TEdge*, 8> Edges;
    TVector<std::pair<TJoinColumn, TJoinColumn>> Filters;
    bool Forward = true;
    bool Reverse = true;

    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right)
        : Left(left), Right(right), All(graph.GetEdges())
    {
        const auto joined = left | right;
        const TEdge* op = nullptr;
        for (const auto& edge : All) {
            if (edge.IsReversed) {
                continue;
            }
            const auto required = edge.Left | edge.Right;
            if (!IsSubset(required, joined) || !Overlaps(required, left) || !Overlaps(required, right)) {
                continue;
            }
            const TEdge* e = &edge;
            if (IsSubset(edge.Left, right) && IsSubset(edge.Right, left)) {
                e = &All[edge.ReversedEdgeId];
            } else if (!IsSubset(edge.Left, left) || !IsSubset(edge.Right, right)) {
                AddFilter(edge);
                continue;
            }

            Edges.push_back(e);
            if (!e->IsCommutative) {
                Forward &= !e->IsReversed;
                Reverse &= e->IsReversed;
            }
            // Prefer a required operator over movable equalities and crosses.
            if (!op || RemovableCross(*op) || (CanFilter(*op) && !CanFilter(*e) && !RemovableCross(*e))) {
                op = e;
            }
        }
        if (!op) {
            Forward = Reverse = false;
            return;
        }
        if (Edges.size() > 1) {
            auto residual = [&](const TEdge* e) {
                if (e->JoinKind == op->JoinKind && e->LeftAny == op->LeftAny && e->RightAny == op->RightAny) {
                    return false;
                }
                AddFilter(e->IsReversed ? All[e->ReversedEdgeId] : *e);
                return true;
            };
            Edges.erase(std::remove_if(Edges.begin(), Edges.end(), residual), Edges.end());
        }
        if (!Filters.empty() && !CanApplyFilters(*op, graph)) {
            Forward = Reverse = false;
        }
    }

    std::optional<double> FilterSelectivity(const TGraph& graph) const {
        if (Filters.empty()) {
            return std::nullopt;
        }
        auto stats = [&](const TJoinColumn& key) -> const TOptimizerStatistics& {
            return graph.GetNodes()[graph.GetNodeId(key.RelName)].RelationOptimizerNode->Stats;
        };
        double selectivity = 1.;
        for (const auto& [left, right] : Filters) {
            selectivity *= EstimateColumnEquality(stats(left), left.AttributeName, stats(right), right.AttributeName);
        }
        return selectivity;
    }

    struct TOrientation {
        const TJoinCut& Cut;
        bool Flipped;

        const TNodeSet& Left() const { return Flipped ? Cut.Right : Cut.Left; }
        const TNodeSet& Right() const { return Flipped ? Cut.Left : Cut.Right; }
        size_t Size() const { return Cut.Edges.size(); }
        const TEdge& Edge(size_t i = 0) const {
            const auto& e = *Cut.Edges[i];
            return Flipped ? Cut.All[e.ReversedEdgeId] : e;
        }
    };

    TOrientation Orient(bool flip) const { return {*this, flip}; }

private:
    static bool RemovableCross(const TEdge& e) {
        return e.JoinKind == Cross && e.LeftJoinKeys.empty() && e.IsCommutative && !e.LeftAny && !e.RightAny;
    }

    // A displaced INNER equality can filter the row selected by ANY.
    // The ANY operator's own keys must stay in ON to select that row.
    static bool CanFilter(const TEdge& e) {
        return e.JoinKind == InnerJoin && !e.LeftJoinKeys.empty() && e.IsCommutative && !e.LeftAny && !e.RightAny;
    }

    void AddFilter(const TEdge& e) {
        if (RemovableCross(e)) {
            return;
        }
        if (!CanFilter(e)) {
            Forward = Reverse = false;
            return;
        }
        for (const auto& [l, r] : Zip(e.LeftJoinKeys, e.RightJoinKeys)) {
            if (!ContainsCondition(Filters, l, r) && !ContainsCondition(Filters, r, l)) {
                Filters.emplace_back(l, r);
            }
        }
    }

    bool CanApplyFilters(const TEdge& op, const TGraph& graph) const {
        // Semi and anti joins expose only one of their inputs.
        const bool left = op.JoinKind == LeftSemi || op.JoinKind == LeftOnly;
        const bool right = op.JoinKind == RightSemi || op.JoinKind == RightOnly;
        if (left || right) {
            const auto inputs = Orient(op.IsReversed);
            const auto& output = left ? inputs.Left() : inputs.Right();
            for (const auto& [a, b] : Filters) {
                if (!output[graph.GetNodeId(a.RelName)] || !output[graph.GetNodeId(b.RelName)]) {
                    return false;
                }
            }
        }
        return true;
    }
};

// A transitive closure can add many copies of one equality across a cut.
// Avoid charging for it again when adding keys to the primary edge. Keep
// every edge for physical choices and every predicate for completion.
struct TJoinKeyBuffer {
    struct TKeys {
        const TVector<TJoinColumn>& Left;
        const TVector<TJoinColumn>& Right;
    };

    template <class TNodeSet>
    TKeys Collect(const TJoinCut<TNodeSet>& cut) {
        const auto& first = *cut.Edges.front();
        TKeys original{first.LeftJoinKeys, first.RightJoinKeys};
        if (cut.Edges.size() == 1) {
            return original;
        }

        Left_.clear();
        Right_.clear();
        for (size_t i = 1; i < cut.Edges.size(); ++i) {
            const auto& e = *cut.Edges[i];
            for (const auto& [l, r] : Zip(e.LeftJoinKeys, e.RightJoinKeys)) {
                if (Contains(Left_.empty() ? original : TKeys{Left_, Right_}, l, r)) {
                    continue;
                }
                if (Left_.empty()) {
                    Left_ = original.Left;
                    Right_ = original.Right;
                }
                Left_.push_back(l);
                Right_.push_back(r);
            }
        }
        return Left_.empty() ? original : TKeys{Left_, Right_};
    }

private:
    static bool Contains(TKeys keys, const TJoinColumn& l, const TJoinColumn& r) {
        const auto pairs = Zip(keys.Left, keys.Right);
        if (!IsEqualNullsKey(l, r) && l.EquivalenceClass && l.EquivalenceClass == r.EquivalenceClass) {
            for (const auto& [a, b] : pairs) {
                // Distinct columns of one relation can be equated by
                // this very join. Both are needed for a composite key.
                if (a.EquivalenceClass == l.EquivalenceClass && b.EquivalenceClass == r.EquivalenceClass &&
                    !IsEqualNullsKey(a, b) && (a.RelName != l.RelName || a.AttributeName == l.AttributeName) &&
                    (b.RelName != r.RelName || b.AttributeName == r.AttributeName)) {
                    return true;
                }
            }
            return false;
        }
        return ContainsCondition(pairs, l, r);
    }

    TVector<TJoinColumn> Left_;
    TVector<TJoinColumn> Right_;
};

} // namespace NKikimr::NKqp
