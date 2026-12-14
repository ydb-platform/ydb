#pragma once

#include "kqp_opt_join_hypergraph.h"

namespace NKikimr::NKqp {

// Dynamic Programming Strikes Back (Moerkotte and Neumann). A subgraph is
// identified by its least vertex. Exclusion sets give each expansion one
// generator. Emit a whole layer before recursing so both children exist at a cut.
template <class TNodeSet, class TSink>
class TDPHypEnumerator {
public:
    TDPHypEnumerator(TJoinHypergraph<TNodeSet>& graph, TSink& sink)
        : Graph_(graph), Sink_(sink)
    {}

    void Enumerate() {
        for (size_t i = Graph_.GetNodes().size(); i-- > 0;) {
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
            const auto& node = Graph_.GetNodes()[bits.Next()];
            neighbors |= node.SimpleNeighborhood;
            for (size_t id : node.ComplexEdgesId) {
                const auto& e = Graph_.GetEdge(id);
                // One representative of a hyperedge endpoint suffices to seed
                // expansion. The complete endpoints are checked at emission.
                if (IsSubset(e.Left, set) && !Overlaps(e.Right, excluded | set | neighbors)) {
                    neighbors.set(GetLowestSetBit(e.Right));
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
        for (size_t i = Graph_.GetNodes().size(); i-- > 0;) {
            if (neighbors[i]) {
                TNodeSet right;
                right.set(i);
                EmitPair(left, right);
                ExpandComplement(left, right, excluded | (neighbors & Prefix(i)));
            }
        }
    }

    void EmitPair(const TNodeSet& left, const TNodeSet& right) {
        if (const auto* edge = Graph_.FindEdgeBetween(left, right)) {
            Sink_.Join(left, right, *edge);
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

    TJoinHypergraph<TNodeSet>& Graph_;
    TSink& Sink_;
};

} // namespace NKikimr::NKqp
