#pragma once

#include "kqp_opt_join_hypergraph.h"
#include "kqp_opt_predicate_selectivity.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/bitmap.h>

#include <bit>
#include <limits>

namespace NKikimr::NKqp {

inline bool ContainsCondition(const auto& conditions, const TJoinColumn& left, const TJoinColumn& right) {
    for (const auto& [a, b] : conditions) {
        if (a == left && b == right && IsEqualNullsKey(a, b) == IsEqualNullsKey(left, right)) {
            return true;
        }
    }
    return false;
}

// Resolve all predicates at a cut, including those on cycles. An edge is
// due at the lowest join containing its whole eligibility set. It bridges
// the cut only if its two endpoints fit on opposite sides.
//
// Suppose AB -> C carries the movable INNER equality B.x = C.x.
// At AB | C it can supply a join key. At AC | B it is due, but AB is split.
// Another edge must supply the join, and B.x = C.x filters its output.
// Reject the cut if the predicate cannot be placed without changing semantics.
template <class TNodeSet>
struct TJoinCut {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;

    const TNodeSet Left;
    const TNodeSet Right;
    const TGraph& Graph;
    TStackVec<const TEdge*, 8> Edges;
    TVector<std::pair<TJoinColumn, TJoinColumn>> PostJoinConditions;
    TStackVec<const TJoinPredicate*, 2> JoinFilters;
    TStackVec<const TJoinPredicate*, 1> PostJoinFilters;
    bool Forward = true;
    bool Reverse = true;

    // The winning tree needs just one cut per join. Scan the edges without
    // keeping the search memo alive.
    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right)
        : Left(left), Right(right), Graph(graph)
    {
        for (const auto& edge : Graph.GetEdges()) {
            const auto used = edge.Left | edge.Right;
            if (!edge.IsReversed && Overlaps(used, left) && Overlaps(used, right)) {
                Add(edge);
            }
        }
        Resolve();
    }

    TJoinCut(const TGraph& graph, const TNodeSet& left, const TNodeSet& right,
             const TDynBitMap& lhs, const TDynBitMap& rhs)
        : Left(left), Right(right), Graph(graph)
    {
        // During search, intersect the incident edge sets without allocating
        // a bitmap. Add still checks for relations outside the union.
        constexpr size_t ChunkBits = std::numeric_limits<TDynBitMap::TChunk>::digits;
        const size_t count = std::min(lhs.GetChunkCount(), rhs.GetChunkCount());
        for (size_t i = 0; i < count; ++i) {
            auto bits = lhs.GetChunks()[i] & rhs.GetChunks()[i];
            while (bits) {
                Add(Graph.GetEdges()[i * ChunkBits + std::countr_zero(bits)]);
                bits &= bits - 1;
            }
        }
        Resolve();
    }

    // Multiplying selectivities assumes independent predicates. A scalar
    // ON condition filters inner pairs, but applying that fraction to an
    // outer join's result would also remove preserved rows.
    std::optional<double> FilterSelectivity() const {
        const bool inner = Edges.front()->JoinKind == InnerJoin;
        if (PostJoinConditions.empty() && PostJoinFilters.empty() && (!inner || JoinFilters.empty())) {
            return std::nullopt;
        }
        auto stats = [&](const TJoinColumn& key) -> const TOptimizerStatistics& {
            return Graph.GetNodes()[Graph.GetNodeId(key.RelName)].RelationOptimizerNode->Stats;
        };
        double selectivity = 1.;
        if (inner) {
            for (const auto* predicate : JoinFilters) {
                selectivity *= predicate->Selectivity;
            }
        }
        for (const auto* predicate : PostJoinFilters) {
            selectivity *= predicate->Selectivity;
        }
        for (const auto& [left, right] : PostJoinConditions) {
            selectivity *= EstimateColumnEquality(stats(left), left.AttributeName, stats(right), right.AttributeName);
        }
        return selectivity;
    }

    // Reverse the view for costing without rebuilding the cut or copying keys.
    struct TOrientation {
        const TJoinCut& Cut;
        bool Flipped;

        const TNodeSet& Left() const { return Flipped ? Cut.Right : Cut.Left; }
        const TNodeSet& Right() const { return Flipped ? Cut.Left : Cut.Right; }
        size_t Size() const { return Cut.Edges.size(); }
        const TEdge& Edge(size_t i = 0) const {
            const auto& e = *Cut.Edges[i];
            return Flipped ? Cut.Graph.GetEdges()[e.ReversedEdgeId] : e;
        }
    };

    TOrientation Orient(bool flip) const { return {*this, flip}; }

    // These are semantic requirements even when an algorithm hint bypasses
    // the provider's cost thresholds.
    bool Supports(TJoinImplementation impl) const {
        const auto& op = *Edges.front();
        if (impl.Algo == EJoinAlgoType::LookupJoin || impl.Algo == EJoinAlgoType::LookupJoinReverse) {
            // Only inner residuals can be tested after fetching matches.
            if (op.LeftJoinKeys.empty() || (op.JoinKind != InnerJoin && !JoinFilters.empty())) {
                return false;
            }
        }
        // Equal keys can have different payloads and hence different matches.
        return impl.Preparation != EJoinPreparation::DistinctRightKeys || (!op.LeftJoinKeys.empty() && JoinFilters.empty());
    }

    template <class F>
    void ForEachKey(F visit) const {
        for (const auto* edge : Edges) {
            for (const auto& [l, r] : Zip(edge->LeftJoinKeys, edge->RightJoinKeys)) {
                visit(l, r);
            }
        }
    }

    // Execution must enforce every distinct ON pair, including equalities
    // counted only once for estimation. Keep the primary key order and
    // the chosen shuffle keys. A join can test x and y but shuffle on x.
    void AddMissingConditions(TJoinOptimizerNode& join) {
        Y_ENSURE(Forward && Edges.front()->JoinKind == join.JoinType &&
            Edges.front()->LeftAny == join.LeftAny && Edges.front()->RightAny == join.RightAny,
            "Cannot place join conditions in the selected tree");

        ForEachKey([&](const auto& l, const auto& r) {
            if (!ContainsCondition(Zip(join.LeftJoinKeys, join.RightJoinKeys), l, r)) {
                join.LeftJoinKeys.push_back(l);
                join.RightJoinKeys.push_back(r);
            }
        });
        for (const auto* predicate : JoinFilters) {
            join.JoinFilters.push_back(*predicate);
        }
        for (const auto* predicate : PostJoinFilters) {
            join.PostJoinFilters.push_back(*predicate);
        }
        join.PostJoinConditions = std::move(PostJoinConditions);
    }

private:
    bool HasPredicates = false;

    void Add(const TEdge& edge) {
        if (!IsSubset(edge.Left | edge.Right, Left | Right)) {
            return;
        }
        const TEdge* e = &edge;
        if (IsSubset(edge.Left, Right) && IsSubset(edge.Right, Left)) {
            e = &Graph.GetEdges()[edge.ReversedEdgeId];
        } else if (!IsSubset(edge.Left, Left) || !IsSubset(edge.Right, Right)) {
            AddFilter(edge);
            return;
        }

        Edges.push_back(e);
        HasPredicates |= !e->Predicates.empty();
        if (!e->IsCommutative) {
            Forward &= !e->IsReversed;
            Reverse &= e->IsReversed;
        }
    }

    void Resolve() {
        // Prefer a required operator, then a movable predicate, then a cross
        // product. A predicate crossing a LEFT JOIN can reject
        // null-extended rows. Adding it to ON would keep them.
        const TEdge* op = nullptr;
        for (auto* e : Edges) {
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
                AddFilter(e->IsReversed ? Graph.GetEdges()[e->ReversedEdgeId] : *e);
                return true;
            };
            Edges.erase(std::remove_if(Edges.begin(), Edges.end(), residual), Edges.end());
        }
        if (HasPredicates) {
            SelectKeys();
        }
        // An inner join already guarantees its ON equalities. On an outer
        // join the same predicate can still reject null-extended rows.
        if (!PostJoinConditions.empty() && op->JoinKind == InnerJoin && !op->LeftAny && !op->RightAny) {
            EraseIf(PostJoinConditions, [&](const auto& filter) {
                const auto& [a, b] = filter;
                return AnyOf(Edges, [&](const TEdge* edge) {
                    const auto keys = Zip(edge->LeftJoinKeys, edge->RightJoinKeys);
                    return ContainsCondition(keys, a, b) || ContainsCondition(keys, b, a);
                });
            });
        }
        if ((!PostJoinConditions.empty() || !PostJoinFilters.empty()) && !CanApplyFilters(*op)) {
            Forward = Reverse = false;
        }
    }

    // Prefer existing columns. For A.id = B.id AND f(A.x) = B.y we can
    // route on id and evaluate f only on matching pairs. With no column
    // equality, the computed key can avoid a Cartesian product instead.
    // Only the active keys reach the provider and distribution property.
    void SelectKeys() {
        const bool haveColumns = AnyOf(Edges, [](auto* e) { return !e->LeftJoinKeys.empty() && !e->IsExpressionKey; });
        const auto* primary = Edges.front();
        auto scalar = [&](const TEdge* e) {
            if (e->IsExpressionKey && !haveColumns) {
                return false;
            }
            for (const auto& predicate : e->Predicates) {
                JoinFilters.push_back(&predicate);
            }
            return e->IsExpressionKey || e->LeftJoinKeys.empty();
        };
        Edges.erase(std::remove_if(Edges.begin(), Edges.end(), scalar), Edges.end());
        // Only keys offer partitioning choices. A purely scalar cut still
        // needs one edge to describe the join operator.
        if (Edges.empty()) {
            Edges.push_back(primary);
        }
    }

    static bool RemovableCross(const TEdge& e) {
        return e.JoinKind == Cross && e.LeftJoinKeys.empty() && e.Predicates.empty() && e.IsCommutative && !e.LeftAny && !e.RightAny;
    }

    // A displaced INNER equality can filter the row selected by ANY.
    // The ANY operator's own keys must stay in ON to select that row.
    static bool CanFilter(const TEdge& e) {
        return e.JoinKind == InnerJoin && (!e.LeftJoinKeys.empty() || !e.Predicates.empty()) &&
            e.IsCommutative && !e.LeftAny && !e.RightAny;
    }

    void AddFilter(const TEdge& e) {
        if (RemovableCross(e)) {
            return;
        }
        if (!CanFilter(e)) {
            Forward = Reverse = false;
            return;
        }
        for (const auto& predicate : e.Predicates) {
            PostJoinFilters.push_back(&predicate);
        }
        // The scalar expression replaces its virtual columns when the
        // operands cannot be computed on opposite sides of this cut.
        if (e.IsExpressionKey) {
            return;
        }
        for (const auto& [l, r] : Zip(e.LeftJoinKeys, e.RightJoinKeys)) {
            if (!ContainsCondition(PostJoinConditions, l, r) && !ContainsCondition(PostJoinConditions, r, l)) {
                PostJoinConditions.emplace_back(l, r);
            }
        }
    }

    bool CanApplyFilters(const TEdge& op) const {
        // Semi and anti joins expose only one of their inputs.
        const bool left = op.JoinKind == LeftSemi || op.JoinKind == LeftOnly;
        const bool right = op.JoinKind == RightSemi || op.JoinKind == RightOnly;
        if (left || right) {
            const auto inputs = Orient(op.IsReversed);
            const auto& output = left ? inputs.Left() : inputs.Right();
            for (const auto* predicate : PostJoinFilters) {
                for (const auto& name : predicate->Relations) {
                    if (!output[Graph.GetNodeId(name)]) {
                        return false;
                    }
                }
            }
            for (const auto& [a, b] : PostJoinConditions) {
                if (!output[Graph.GetNodeId(a.RelName)] || !output[Graph.GetNodeId(b.RelName)]) {
                    return false;
                }
            }
        }
        return true;
    }
};

// Transitive closure can add redundant keys. If AB enforces A.x = B.x,
// then A.x = C.x and B.x = C.x constrain the same value at AB | C. Count
// it once for estimation. Keep both edges for shuffles and completion.
struct TJoinKeys {
    TJoinKeyList Left;
    TJoinKeyList Right;

    template <class TNodeSet>
    explicit TJoinKeys(const TJoinCut<TNodeSet>& cut) {
        cut.ForEachKey([&](const auto& l, const auto& r) {
            if (Left.empty() || !Contains(l, r)) {
                Left.Add(l);
                Right.Add(r);
            }
        });
    }

private:
    bool Contains(const TJoinColumn& l, const TJoinColumn& r) const {
        const auto pairs = Zip(Left, Right);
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
};

} // namespace NKikimr::NKqp
