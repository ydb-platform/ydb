#pragma once

#include "kqp_opt_join_hypergraph.h"
#include "kqp_opt_join_keys.h"
#include "kqp_opt_predicate_selectivity.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/bitmap.h>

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

    // Every legal plan for a relation set has enforced all predicates
    // whose eligibility sets it contains. Cache this once for the group.
    struct TIndex {
        TDynBitMap Incident;
        TVector<ui32> Equalities;

        static TIndex Combine(const TIndex& lhs, const TIndex& rhs, const TJoinKeys& keys) {
            return {lhs.Incident | rhs.Incident, keys.SaveEqualities()};
        }
    };

    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right,
             const TIndex& lhs, const TIndex& rhs)
        : Left_(left)
        , Right_(right)
        , Graph_(graph)
    {
        // During search, intersect the incident edge sets without allocating
        // a bitmap. Add still checks for relations outside the union.
        constexpr size_t ChunkBits = std::numeric_limits<TDynBitMap::TChunk>::digits;
        const size_t count = std::min(lhs.Incident.GetChunkCount(), rhs.Incident.GetChunkCount());
        for (size_t i = 0; i < count; ++i) {
            auto bits = lhs.Incident.GetChunks()[i] & rhs.Incident.GetChunks()[i];
            while (bits) {
                Add(Graph_.GetEdges()[i * ChunkBits + std::countr_zero(bits)]);
                bits &= bits - 1;
            }
        }
        Resolve();
    }

    // Use the source columns' statistics. Multiplying selectivities assumes
    // the remaining residual equalities are independent.
    std::optional<double> FilterSelectivity() const {
        if (Filters_.empty()) {
            return std::nullopt;
        }
        auto stats = [&](const TJoinColumn& key) -> const TOptimizerStatistics& {
            return Graph_.GetNodes()[Graph_.GetNodeId(key.RelName)].RelationOptimizerNode->Stats;
        };
        double selectivity = 1.;
        for (const auto& [left, right] : Filters_) {
            selectivity *= EstimateColumnEquality(stats(left), left.AttributeName, stats(right), right.AttributeName);
        }
        return selectivity;
    }

    bool IsValid() const { return Forward_ || Reverse_; }
    bool CanSwap() const { return Forward_ && Reverse_; }

    // One resolution per unordered pair. Keep every edge available for
    // physical choices, even when some ON comparisons are redundant.
    struct TOrientation {
        const TJoinCut& Cut;
        bool Flipped;

        const TNodeSet& Left() const { return Flipped ? Cut.Right_ : Cut.Left_; }
        const TNodeSet& Right() const { return Flipped ? Cut.Left_ : Cut.Right_; }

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
        Y_ASSERT(Forward_);
        return {*this, false};
    }

    // The provider sees only independent comparisons. A post-join filter
    // becomes a guarantee for the parent after we have selected the ON keys.
    TJoinKeys SearchKeys(const TIndex& lhs, const TIndex& rhs) const {
        TJoinKeys keys(lhs.Equalities, rhs.Equalities);
        CollectKeys(keys);
        keys.RecordEqualities(Filters_);
        return keys;
    }

    void ApplyConditions(TJoinOptimizerNode& join, const TEdge* required = nullptr) {
        Y_ENSURE(Forward_ && Edges_.front()->JoinKind == join.JoinType &&
            Edges_.front()->LeftAny == join.LeftAny && Edges_.front()->RightAny == join.RightAny,
            "Cannot place join conditions in the selected tree");

        // Recreate the children's guarantees after releasing the search memo.
        TJoinKeys keys;
        for (const auto& edge : Graph_.GetEdges()) {
            const auto used = edge.Left | edge.Right;
            if (!edge.IsReversed && (IsSubset(used, Left_) || IsSubset(used, Right_))) {
                keys.RecordEqualities(Zip(edge.LeftJoinKeys, edge.RightJoinKeys));
            }
        }
        CollectKeys(keys, required);
        join.LeftJoinKeys.assign(keys.Left.begin(), keys.Left.end());
        join.RightJoinKeys.assign(keys.Right.begin(), keys.Right.end());
        join.PostJoinConditions = std::move(Filters_);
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
        if (!e->IsCommutative) {
            Forward_ &= !e->IsReversed;
            Reverse_ &= e->IsReversed;
        }
    }

    void Resolve() {
        // Prefer a required operator, then a movable equality, then a cross
        // product. An equality crossing a LEFT JOIN may have to reject
        // null-extended rows. Adding it to ON would keep them.
        const TEdge* op = nullptr;
        for (auto* e : Edges_) {
            if (!op || RemovableCross(*op) || (CanFilter(*op) && !CanFilter(*e) && !RemovableCross(*e))) {
                op = e;
            }
        }
        if (!op) {
            Forward_ = Reverse_ = false;
            return;
        }
        if (Edges_.size() > 1) {
            auto residual = [&](const TEdge* e) {
                if (e->JoinKind == op->JoinKind && e->LeftAny == op->LeftAny && e->RightAny == op->RightAny) {
                    return false;
                }
                AddFilter(e->IsReversed ? Graph_.GetEdges()[e->ReversedEdgeId] : *e);
                return true;
            };
            Edges_.erase(std::remove_if(Edges_.begin(), Edges_.end(), residual), Edges_.end());
        }
        // An inner join already guarantees its ON equalities. On an outer
        // join the same predicate can still reject null-extended rows.
        if (!Filters_.empty() && op->JoinKind == InnerJoin && !op->LeftAny && !op->RightAny) {
            EraseIf(Filters_, [&](const auto& filter) {
                const auto& [a, b] = filter;
                return AnyOf(Edges_, [&](const TEdge* edge) {
                    const auto keys = Zip(edge->LeftJoinKeys, edge->RightJoinKeys);
                    return ContainsCondition(keys, a, b) || ContainsCondition(keys, b, a);
                });
            });
        }
        if (!Filters_.empty() && !CanApplyFilters(*op)) {
            Forward_ = Reverse_ = false;
        }
    }

    void CollectKeys(TJoinKeys& keys, const TEdge* required = nullptr) const {
        if (required) {
            keys.Require(*required);
        }
        for (const auto* edge : Edges_) {
            if (edge != required) {
                keys.Add(*edge);
            }
        }
    }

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
            Forward_ = Reverse_ = false;
            return;
        }
        for (const auto& [l, r] : Zip(e.LeftJoinKeys, e.RightJoinKeys)) {
            if (!ContainsCondition(Filters_, l, r) && !ContainsCondition(Filters_, r, l)) {
                Filters_.emplace_back(l, r);
            }
        }
    }

    bool CanApplyFilters(const TEdge& op) const {
        // Semi and anti joins expose only one of their inputs.
        const bool left = op.JoinKind == LeftSemi || op.JoinKind == LeftOnly;
        const bool right = op.JoinKind == RightSemi || op.JoinKind == RightOnly;
        if (left || right) {
            const TOrientation inputs{*this, op.IsReversed};
            const auto& output = left ? inputs.Left() : inputs.Right();
            for (const auto& [a, b] : Filters_) {
                if (!output[Graph_.GetNodeId(a.RelName)] || !output[Graph_.GetNodeId(b.RelName)]) {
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
    TVector<std::pair<TJoinColumn, TJoinColumn>> Filters_;
    bool Forward_ = true;
    bool Reverse_ = true;
};

} // namespace NKikimr::NKqp
