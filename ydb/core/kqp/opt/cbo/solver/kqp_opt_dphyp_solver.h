#pragma once

#include "kqp_opt_join_hypergraph.h"

namespace NKikimr::NKqp {

// Dynamic Programming Strikes Back (Moerkotte and Neumann). A subgraph is
// identified by its least vertex. Exclusion sets give each expansion one
// generator. Emit a whole layer before recursing so both child frontiers
// are complete when a cut is consumed.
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
        // Index final endpoints, independent of how the graph was built.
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

    static TNodeSet NextSubset(TNodeSet prev, const TNodeSet& mask) {
        if constexpr (std::is_same_v<TNodeSet, std::bitset<64>>) {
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

    TNodeSet Neighbors(const TNodeSet& set, const TNodeSet& excluded) const {
        TNodeSet neighbors;
        for (TSetBitsIt<TNodeSet> bits(set); bits.HasNext();) {
            const auto& node = Nodes_[bits.Next()];
            neighbors |= node.Simple;
            for (const auto* edge : node.Complex) {
                // One representative of a hyperedge endpoint suffices to seed
                // expansion. The complete endpoints are checked at emission.
                if (IsSubset(edge->Left, set) && !Overlaps(edge->Right, excluded | set | neighbors)) {
                    neighbors.set(GetLowestSetBit(edge->Right));
                }
            }
        }
        return neighbors & ~excluded;
    }

    void Expand(const TNodeSet& left, const TNodeSet& excluded) {
        const auto neighbors = Neighbors(left, excluded);
        Subsets(neighbors, [&](const auto& next) {
            if (Sink_.Contains(left | next)) {
                Emit(left | next);
            }
        });
        Subsets(neighbors, [&](const auto& next) { Expand(left | next, excluded | neighbors); });
    }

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
                ExpandComplement(left, right, excluded | (neighbors & Prefix(i)));
            }
        }
    }

    void EmitPair(const TNodeSet& left, const TNodeSet& right) {
        // A representative can seed the search before the whole endpoint
        // is present. Require a real bridge before emitting the pair.
        for (TSetBitsIt<TNodeSet> bits(right); bits.HasNext();) {
            const auto& node = Nodes_[bits.Next()];
            if (Overlaps(node.Simple, left) || AnyOf(node.Complex, [&](const TEdge* edge) {
                    return edge->Bridges(right, left);
                })) {
                Sink_.Join(left, right);
                return;
            }
        }
    }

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
