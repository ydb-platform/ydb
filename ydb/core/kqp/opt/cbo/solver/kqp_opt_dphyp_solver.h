#pragma once

#include "kqp_opt_join_hypergraph.h"

namespace NKikimr::NKqp {

// Bottom-up DPHyp. See Moerkotte and Neumann, "Dynamic Programming Strikes Back"
// (SIGMOD 2008), Sections 2.3 and 3.
//
// The unit of work is a csg-cmp pair. A connected subgraph (csg) and
// a connected complement (cmp) are disjoint and joined by at least one
// edge. The complement is relative to their union. On the path A-B-C-D,
// AB | C is a valid cut of ABC even though D lies outside it.
//
// The sink seeds the singleton plans. We emit each cut once, with both child
// groups complete. Sink_.Join considers the legal input orders and updates
// the plans for the union. This separates graph traversal from plan selection.
template <class TNodeSet, class TSink>
class TDPHypEnumerator {
    using TEdge = typename TJoinHypergraph<TNodeSet>::TEdge;

    struct TNeighborhood {
        TNodeSet Simple;
        TVector<const TEdge*> Complex;
    };

public:
    TDPHypEnumerator(const TJoinHypergraph<TNodeSet>& graph, TSink& sink)
        : Sink_(sink), Nodes_(graph.GetNodes().size())
    {
        // Index the final endpoints after any join hints have widened them.
        // A set containing the entire source also contains its least vertex,
        // so each directed hyperedge needs just one index entry.
        for (const auto& edge : graph.GetEdges()) {
            auto& node = Nodes_[GetLowestSetBit(edge.Left)];
            if (edge.IsSimple()) {
                node.Simple |= edge.Right;
            } else {
                node.Complex.push_back(&edge);
            }
        }
    }

    void Enumerate() {
        // Each left set grows from its least vertex i. Prefix(i) excludes
        // vertices 0 through i, so every right set has a larger minimum
        // and has already been processed by the descending loop.
        for (size_t i = Nodes_.size(); i-- > 0;) {
            TNodeSet singleton;
            singleton.set(i);
            Emit(singleton);
            Expand(singleton, Prefix(i));
        }
    }

private:
    static TNodeSet Prefix(size_t last) {
        return ~TNodeSet{} >> (TNodeSet{}.size() - 1 - last);
    }

    // Count in the bit positions of mask. For 1010 the nonempty subsets
    // are 0010, 1000, 1010. Every proper subset precedes its supersets.
    static TNodeSet NextSubset(TNodeSet prev, const TNodeSet& mask) {
        if constexpr (std::is_same_v<TNodeSet, std::bitset<64>>) {
            // Set the gaps to ones so the carry skips them (Vance and Maier, SIGMOD 1996).
            return TNodeSet((prev | ~mask).to_ullong() + 1) & mask;
        } else {
            for (TSetBitsIt<TNodeSet> bits(mask); bits.HasNext();) {
                const size_t i = bits.Next();
                prev.flip(i);
                if (prev[i]) {
                    break;
                }
            }
            return prev;
        }
    }

    template <class F>
    void Subsets(const TNodeSet& mask, F visit) {
        TNodeSet subset;
        while (subset != mask) {
            subset = NextSubset(subset, mask);
            Sink_.CheckTimeout();
            visit(subset);
        }
    }

    // N(S, X) finds neighbors of S outside the exclusion set X. A hyperedge
    // AB -> CD needs all of AB in S and all of CD outside S and X. One
    // representative of CD suffices. Use an existing neighbor if possible,
    // otherwise pick the least vertex of CD.
    TNodeSet Neighbors(const TNodeSet& set, const TNodeSet& excluded) const {
        TNodeSet neighbors;
        for (TSetBitsIt<TNodeSet> bits(set); bits.HasNext();) {
            const auto& node = Nodes_[bits.Next()];
            neighbors |= node.Simple;
            for (const auto* edge : node.Complex) {
                if (IsSubset(edge->Left, set) && !Overlaps(edge->Right, excluded | set | neighbors)) {
                    neighbors.set(GetLowestSetBit(edge->Right));
                }
            }
        }
        return neighbors & ~excluded;
    }

    // EnumerateCsgRec. Finish the current neighborhood before descending
    // so that smaller sets contribute all their plans before reuse. Each
    // branch has chosen its subset of neighbors, so exclude the entire
    // neighborhood from further choices in that branch.
    void Expand(const TNodeSet& left, const TNodeSet& excluded) {
        const auto neighbors = Neighbors(left, excluded);
        Subsets(neighbors, [&](const auto& next) {
            if (Sink_.Contains(left | next)) {
                Emit(left | next);
            }
        });
        // Recurse even when Contains failed. A partial endpoint may grow
        // into a connected set, or a different split may yield a valid plan.
        Subsets(neighbors, [&](const auto& next) { Expand(left | next, excluded | neighbors); });
    }

    // EmitCsg. Keep the least vertex of the union on the left. The solver
    // can still place that input on either side of a commutative join.
    void Emit(const TNodeSet& left) {
        const auto excluded = left | Prefix(GetLowestSetBit(left));
        const auto neighbors = Neighbors(left, excluded);
        if (neighbors.none()) {
            return;
        }
        for (size_t i = Nodes_.size(); i-- > 0;) {
            if (neighbors[i]) {
                TNodeSet right;
                right.set(i);
                EmitPair(left, right);
                // A complement can contain several seeds. Grow it only from
                // the smallest. In a triangle A < B < C, seed C excludes B,
                // so only B produces A | BC. See B_i(N) in Moerkotte's
                // "A Simple Plan Generator", slide 33 (EmitCsg).
                ExpandComplement(left, right, excluded | (neighbors & Prefix(i)));
            }
        }
    }

    void EmitPair(const TNodeSet& left, const TNodeSet& right) {
        // AB -> CD alone cannot justify AB | C. One complete bridge is
        // enough here. TJoinCut collects all predicates for the pair.
        auto bridges = [&](const TEdge* edge) { return edge->Bridges(right, left); };
        for (TSetBitsIt<TNodeSet> bits(right); bits.HasNext();) {
            const auto& node = Nodes_[bits.Next()];
            if (Overlaps(node.Simple, left) || AnyOf(node.Complex, bridges)) {
                Sink_.Join(left, right);
                return;
            }
        }
    }

    // EnumerateCmpRec uses the same two passes with the left set fixed.
    void ExpandComplement(const TNodeSet& left, const TNodeSet& right, const TNodeSet& excluded) {
        const auto neighbors = Neighbors(right, excluded);
        Subsets(neighbors, [&](const auto& next) {
            if (Sink_.Contains(right | next)) {
                EmitPair(left, right | next);
            }
        });
        Subsets(neighbors, [&](const auto& next) { ExpandComplement(left, right | next, excluded | neighbors); });
    }

    TSink& Sink_;
    TVector<TNeighborhood> Nodes_;
};

} // namespace NKikimr::NKqp
