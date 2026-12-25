#pragma once

#include "kqp_opt_join_hypergraph.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/algorithm.h>
#include <util/generic/bitmap.h>

#include <algorithm>
#include <bit>
#include <limits>

namespace NKikimr::NKqp {

// Resolve all predicates at a cut, including those on cycles. An edge is
// due at the lowest join containing its whole eligibility set. It bridges
// the cut only if its two endpoints fit on opposite sides.
//
// Suppose AB -> C carries the movable INNER equality B.x = C.x.
// At AB | C it can supply a join key. At AC | B it is due, but AB is split.
// Another edge must supply the join, and B.x = C.x filters its output.
// Reject the cut if the predicate cannot be placed without changing semantics.
template <class TNodeSet>
class TJoinCut {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;

public:
    // The winning tree needs just one cut per join. Scan the edges without
    // keeping the search memo alive.
    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right)
        : Left_(left)
        , Right_(right)
        , Graph_(graph)
    {
        for (const auto& edge : Graph_.GetEdges()) {
            const auto used = edge.Left | edge.Right;
            if (!edge.IsReversed && Overlaps(used, left) && Overlaps(used, right)) {
                Add(edge);
            }
        }
        Resolve();
    }

    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right,
             const TDynBitMap& leftEdges, const TDynBitMap& rightEdges)
        : Left_(left)
        , Right_(right)
        , Graph_(graph)
    {
        // During search, intersect the incident edge sets without allocating
        // a bitmap. Add still checks for relations outside the union.
        constexpr size_t ChunkBits = std::numeric_limits<TDynBitMap::TChunk>::digits;
        const size_t count = std::min(leftEdges.GetChunkCount(), rightEdges.GetChunkCount());
        for (size_t i = 0; i < count; ++i) {
            auto bits = leftEdges.GetChunks()[i] & rightEdges.GetChunks()[i];
            while (bits) {
                Add(Graph_.GetEdges()[i * ChunkBits + std::countr_zero(bits)]);
                bits &= bits - 1;
            }
        }
        Resolve();
    }

    bool IsValid() const { return Forward_ || Reverse_; }
    bool CanSwap() const { return Forward_ && Reverse_; }

    const auto& JoinFilters() const { return JoinFilters_; }
    const auto& PostJoinFilters() const { return PostJoinFilters_; }

    // Even a forced lookup needs a key. Only an inner residual can run
    // after the lookup without changing which rows the join preserves.
    bool Supports(EJoinAlgoType algo) const {
        if (algo == EJoinAlgoType::LookupJoin || algo == EJoinAlgoType::LookupJoinReverse) {
            const auto& op = *Edges_.front();
            return !op.LeftJoinKeys.empty() && (op.JoinKind == InnerJoin || JoinFilters_.empty());
        }
        return true;
    }

    // One resolution per unordered pair. Keep every key edge available for
    // physical choices, even when some ON comparisons are redundant.
    struct TOrientation {
        const TJoinCut& Cut;
        bool Flipped;

        const TNodeSet& Left() const { return Flipped ? Cut.Right_ : Cut.Left_; }
        const TNodeSet& Right() const { return Flipped ? Cut.Left_ : Cut.Right_; }
        const auto& FilterEdges() const { return Cut.FilterEdges_; }

        const TEdge& PrimaryEdge() const { return Edge(0); }
        size_t EdgeCount() const { return Cut.Edges_.size(); }
        const TEdge& Edge(size_t i) const {
            const auto& edge = *Cut.Edges_[i];
            return Flipped ? Cut.Graph_.GetEdges()[edge.ReversedEdgeId] : edge;
        }

        TOrientation Swapped() const { return {Cut, !Flipped}; }
    };

    // DPHyp orders the pair by vertex ID. Prefer the original edge direction
    // when both orders are legal so cost ties stay stable.
    TOrientation Preferred() const {
        Y_ASSERT(IsValid());
        return {*this, !Forward_ || (Reverse_ && Edges_.front()->IsReversed)};
    }

    TOrientation AsGiven() const {
        Y_ENSURE(Forward_, "Cannot place join conditions in the selected order");
        return {*this, false};
    }

private:
    void Add(const TEdge& edge) {
        if (!IsSubset(edge.Left | edge.Right, Left_ | Right_)) {
            return;
        }
        const TEdge* e = &edge;
        if (IsSubset(edge.Left, Right_) && IsSubset(edge.Right, Left_)) {
            e = &Graph_.GetEdges()[edge.ReversedEdgeId];
        } else if (!IsSubset(edge.Left, Left_) || !IsSubset(edge.Right, Right_)) {
            AddFilter(edge);
            return;
        }

        Edges_.push_back(e);
        HasPredicates_ |= !e->Predicates.empty();
        if (!e->IsCommutative) {
            Forward_ &= !e->IsReversed;
            Reverse_ &= e->IsReversed;
        }
    }

    // In increasing order of precedence. Only ordinary INNER predicates
    // can move to a filter. ANY needs its whole match key to select a row.
    enum class ERole { RemovableCross, MovablePredicate, RequiredOperator };

    static ERole Role(const TEdge& edge) {
        if (edge.IsCommutative && !edge.LeftAny && !edge.RightAny) {
            if (edge.JoinKind == Cross && edge.LeftJoinKeys.empty() && edge.Predicates.empty()) {
                return ERole::RemovableCross;
            }
            if (edge.JoinKind == InnerJoin && (!edge.LeftJoinKeys.empty() || !edge.Predicates.empty())) {
                return ERole::MovablePredicate;
            }
        }
        return ERole::RequiredOperator;
    }

    void Resolve() {
        if (Edges_.empty()) {
            Forward_ = Reverse_ = false;
            return;
        }
        // Most cuts, including dense INNER joins, have a single operator.
        // Only rank edges when they disagree on which operator to apply.
        auto sameOperator = [](const TEdge* a, const TEdge* b) {
            return a->JoinKind == b->JoinKind && a->LeftAny == b->LeftAny && a->RightAny == b->RightAny;
        };
        auto matchesFirst = [&](const TEdge* e) { return sameOperator(Edges_.front(), e); };
        if (!AllOf(Edges_.begin() + 1, Edges_.end(), matchesFirst)) {
            // An equality crossing a LEFT JOIN may have to reject null-extended
            // rows. Putting it in ON would keep them.
            const auto* op = *MaxElementBy(Edges_, [](const TEdge* e) { return Role(*e); });
            EraseIf(Edges_, [&](const TEdge* e) {
                if (sameOperator(op, e)) {
                    return false;
                }
                AddFilter(e->IsReversed ? Graph_.GetEdges()[e->ReversedEdgeId] : *e);
                return true;
            });
        }
        if (HasPredicates_) {
            SelectKeys();
        }
        if ((!FilterEdges_.empty() || !PostJoinFilters_.empty()) && !CanApplyFilters(*Edges_.front())) {
            Forward_ = Reverse_ = false;
        }
    }

    // For A.id = B.id AND f(A.x) = B.y, route on id and evaluate f only
    // on matching pairs. With no column equality, the computed key can
    // avoid a Cartesian product instead. Never apply the equality twice.
    void SelectKeys() {
        const bool haveColumns = AnyOf(Edges_, [](const TEdge* e) {
            return !e->LeftJoinKeys.empty() && !e->IsExpressionKey;
        });
        const auto* primary = Edges_.front();
        EraseIf(Edges_, [&](const TEdge* e) {
            if (e->IsExpressionKey && !haveColumns) {
                return false;
            }
            for (const auto& predicate : e->Predicates) {
                JoinFilters_.push_back(&predicate);
            }
            return e->IsExpressionKey || e->LeftJoinKeys.empty();
        });
        // Only keys offer partitioning choices. A purely scalar cut still
        // needs one edge to describe the join operator.
        if (Edges_.empty()) {
            Edges_.push_back(primary);
        }
    }

    void AddFilter(const TEdge& e) {
        switch (Role(e)) {
            case ERole::RemovableCross:
                return;
            case ERole::RequiredOperator:
                Forward_ = Reverse_ = false;
                return;
            case ERole::MovablePredicate:
                for (const auto& predicate : e.Predicates) {
                    PostJoinFilters_.push_back(&predicate);
                }
                // A split expression is evaluated as a scalar above the
                // join. Its virtual columns are unavailable here.
                if (!e.IsExpressionKey && !e.LeftJoinKeys.empty()) {
                    FilterEdges_.push_back(&e);
                }
                return;
        }
    }

    bool CanApplyFilters(const TEdge& op) const {
        // Semi and anti joins expose only one of their inputs.
        const bool left = op.JoinKind == LeftSemi || op.JoinKind == LeftOnly;
        const bool right = op.JoinKind == RightSemi || op.JoinKind == RightOnly;
        if (left || right) {
            const TOrientation inputs{*this, op.IsReversed};
            const auto& output = left ? inputs.Left() : inputs.Right();
            for (const auto* predicate : PostJoinFilters_) {
                for (const auto& name : predicate->Relations) {
                    if (!output[Graph_.GetNodeId(name)]) {
                        return false;
                    }
                }
            }
            const auto visible = [&](const TJoinColumn& column) { return output[Graph_.GetNodeId(column.RelName)]; };
            for (const auto* edge : FilterEdges_) {
                if (!AllOf(edge->LeftJoinKeys, visible) || !AllOf(edge->RightJoinKeys, visible)) {
                    return false;
                }
            }
        }
        return true;
    }

    const TNodeSet Left_;
    const TNodeSet Right_;
    const TGraph& Graph_;
    TStackVec<const TEdge*, 8> Edges_;
    TStackVec<const TEdge*, 2> FilterEdges_;
    TStackVec<const TJoinPredicate*, 2> JoinFilters_;
    TStackVec<const TJoinPredicate*, 1> PostJoinFilters_;
    bool HasPredicates_ = false;
    bool Forward_ = true;
    bool Reverse_ = true;
};

} // namespace NKikimr::NKqp
