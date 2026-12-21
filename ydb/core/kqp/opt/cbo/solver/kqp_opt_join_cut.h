#pragma once

#include "kqp_opt_join_condition_completion.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

namespace NKikimr::NKqp {

// All edges are oriented from Left to Right. A plain INNER equality can
// accompany a constrained operator as a post-join filter. It is then neither
// a join key nor a valid reason to repartition that operator's inputs.
template <class TNodeSet>
struct TJoinCut {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;

    const TNodeSet& Left;
    const TNodeSet& Right;
    const TVector<TEdge>& All;
    TStackVec<const TEdge*, 8> Edges;
    bool Forward = true;
    bool Reverse = true;

    TJoinCut(TGraph& graph, const TNodeSet& left, const TNodeSet& right, const TEdge& first)
        : Left(left), Right(right), All(graph.GetEdges())
    {
        // FindEdgeBetween already checked everything preceding first.
        using namespace NJoinConditionCompletion;
        const auto* op = &first;
        for (auto* e = &first; e != All.data() + All.size(); ++e) {
            if (e != &first && !e->Bridges(left, right)) {
                continue;
            }
            Edges.push_back(e);
            if (!e->IsCommutative) {
                Forward &= !e->IsReversed;
                Reverse &= e->IsReversed;
            }
            // A mandatory operator takes precedence over a movable
            // equality, which in turn takes precedence over a cross join.
            if (IsRemovableCross(*op) || (CanBeFilter(*op) && !CanBeFilter(*e) && !IsRemovableCross(*e))) {
                op = e;
            }
        }
        if (Edges.size() == 1) {
            return;
        }
        auto residual = [&](const TEdge* e) {
            if (e->JoinKind == op->JoinKind && e->LeftAny == op->LeftAny && e->RightAny == op->RightAny) {
                return false;
            }
            if (!IsRemovableCross(*e) && !CanBeFilter(*e)) {
                Forward = Reverse = false;
            }
            return true;
        };
        Edges.erase(std::remove_if(Edges.begin(), Edges.end(), residual), Edges.end());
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
        return NJoinConditionCompletion::ContainsCondition(pairs, l, r);
    }

    TVector<TJoinColumn> Left_;
    TVector<TJoinColumn> Right_;
};

} // namespace NKikimr::NKqp
