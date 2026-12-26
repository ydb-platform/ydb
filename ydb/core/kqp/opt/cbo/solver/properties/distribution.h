#pragma once

#include "../kqp_opt_join_properties.h"

#include <limits>

namespace NKikimr::NKqp {

// Track hash partitions that a later join can reuse. For an inner join on
// A.x = B.y, a partition on A.x can also satisfy a request for B.y once
// the ordering state machine learns the equality.
//
// The state machine adapts the inference of orderings from functional
// dependencies (FDs) in Neumann and Moerkotte, "A Combined Framework for
// Grouping and Order Optimization" (VLDB 2004), Section 2.5.
class TDistributionProperty {
    using TStats = TOptimizerStatistics;
    using TFDSet = TOrderingsStateMachine::TFDSet;

public:
    // Cache the facts used in repeated dominance tests when the plan is built.
    struct TState {
        TOrderingsStateMachine::TLogicalOrderings Orderings;
        TFDSet FDs;
        i64 Arity;
        bool HasOrdering;
        double ByteSize;

        explicit TState(const TStats& stats)
            : Orderings(stats.LogicalOrderings)
            , FDs(Orderings.GetFDs())
            , Arity(Orderings.GetShuffleHashFuncArgsCount())
            , HasOrdering(Orderings.HasState())
            , ByteSize(stats.ByteSize)
        {}

        bool Covers(const TState& other) const {
            // A later equality can activate an FD even if it is unused here.
            if ((FDs & other.FDs) != other.FDs) {
                return false;
            }
            auto rhs = other.Orderings;
            return !other.HasOrdering || (Arity == other.Arity && rhs.IsSubsetOf(Orderings));
        }
    };

    explicit TDistributionProperty(const TOrderingsStateMachine& fsm, bool allowBothSides = false)
        : FSM_(fsm)
        , AllowBothSides_(allowBothSides)
    {}

    TState Seed(const TStats& stats) const {
        return TState(stats);
    }

    bool Covers(const TState& a, const TState& b) const {
        return a.Covers(b);
    }

    struct TInput {
        i64 Key;
        i64 Arity;
        bool Partitioned;
        bool Preserve;
        bool UseFDs;

        // A missing partition can always be supplied by an exchange.
        bool Accepts(const TState&) const { return true; }

        // Reuse requires a matching key order and one hash argument per
        // join key. Even if x = y, hash(x, y) need not equal hash(x).
        bool Compatible(const TState& state) const {
            auto orderings = state.Orderings;
            return state.Arity == Arity && orderings.ContainsShuffle(Key);
        }

        // A map join can pass the probe partition through. A grace join can
        // replace it with an exchange. Keep any FDs that reach the output
        // even when the partition itself is discarded.
        bool Covers(const TState& a, const TState& b) const {
            if (Preserve && !Partitioned) {
                return a.Covers(b);
            }
            return (!UseFDs || (a.FDs & b.FDs) == b.FDs) &&
                (!Partitioned || !Compatible(b) || (Compatible(a) && (!Preserve || a.Covers(b))));
        }
    };

    struct TRule {
        TInput Left;
        TInput Right;
        const TOrderingsStateMachine& FSM;
        TFDSet FDs;
        bool Reversed;
        bool AllowBothSides;
        bool Alternative = false;

        TStackVec<TJoinActions, 2> Choices(const TState& left, const TState& right, TJoinActions actions) const {
            actions.Alternative |= Alternative;
            TStackVec<TJoinActions, 2> result;
            if (Left.Partitioned) {
                actions.HasShuffleDecision = true;
                if (!Left.Compatible(left)) {
                    actions.ShuffleLeft = Left.Key;
                }
                if (!Right.Compatible(right)) {
                    actions.ShuffleRight = Right.Key;
                }
                // If A and B are both partitioned on id, A.id = B.id needs
                // no exchange when AllowBothSides is set. Otherwise price
                // both placements since the provider may charge by row.
                // Offer the smaller input by bytes first to break ties.
                if (!AllowBothSides && !actions.ShuffleLeft && !actions.ShuffleRight) {
                    auto other = actions;
                    actions.ShuffleLeft = Left.Key;
                    other.ShuffleRight = Right.Key;
                    if (left.ByteSize < right.ByteSize) {
                        std::swap(actions, other);
                    }
                    result.push_back(other);
                }
            }
            result.push_back(actions);
            return result;
        }

        TState Deliver(TStats& out, const TState& left, const TState& right, const TJoinActions& actions) const {
            auto state = FSM.CreateState();
            // Retain a preserved input's state even when the machine lacks
            // the join equality. For an inner join, prefer the physical left
            // input if both are reused. After two exchanges prefer a registered
            // key, breaking ties in favor of the original edge's left key.
            if (Left.Preserve && !actions.ShuffleLeft) {
                state = left.Orderings;
            } else if (Right.Preserve && !actions.ShuffleRight) {
                state = right.Orderings;
            } else if (Left.Preserve && Right.Preserve) {
                const bool useLeft = Right.Key < 0 || (Left.Key >= 0 && !Reversed);
                state.SetOrdering(useLeft ? Left.Key : Right.Key);
            } else if (Left.Preserve) {
                state.SetOrdering(Left.Key);
            } else if (Right.Preserve) {
                state.SetOrdering(Right.Key);
            }
            auto fds = FDs;
            if (Left.UseFDs) {
                fds |= left.FDs;
            }
            if (Right.UseFDs) {
                fds |= right.FDs;
            }
            state.InduceNewOrderings(fds);
            out.LogicalOrderings = state;
            return TState(out);
        }
    };

    template <class TEdge>
    TRule Bind(const TEdge& edge, EJoinAlgoType algo) const {
        const auto kind = edge.ExecutionKind();
        // A cross join broadcasts the right side even when implemented by a hash join.
        const bool partitioned = !edge.LeftJoinKeys.empty() && kind != Cross &&
            (algo == EJoinAlgoType::GraceJoin || algo == EJoinAlgoType::ReverseBlockJoin);
        const bool right = kind == RightJoin || kind == RightOnly || kind == RightSemi;
        const bool full = kind == OuterJoin || kind == Exclusion;
        const bool both = kind == InnerJoin || kind == Cross;
        const bool probeLeft = kind == Cross || edge.LeftJoinKeys.empty() ||
            algo == EJoinAlgoType::MapJoin || algo == EJoinAlgoType::LookupJoin;
        const bool probeRight = algo == EJoinAlgoType::LookupJoinReverse;

        // Partitioned requires a specific input layout. Preserve means that
        // this side can describe the output layout. For A LEFT JOIN B on id,
        // unmatched rows can have a null B.id in different partitions.
        // Only A can supply a partition guarantee or FDs.
        TInput lhs{.Key = edge.LeftJoinKeysShuffleOrderingIdx, .Arity = static_cast<i64>(edge.LeftJoinKeys.size()),
            .Partitioned = partitioned,
            .Preserve = !full && !right && (partitioned || probeLeft),
            .UseFDs = !full && !right};
        TInput rhs{.Key = edge.RightJoinKeysShuffleOrderingIdx, .Arity = static_cast<i64>(edge.RightJoinKeys.size()),
            .Partitioned = partitioned,
            .Preserve = ((right || kind == InnerJoin) && partitioned) || ((right || both) && probeRight),
            .UseFDs = right || both};
        return {lhs, rhs, FSM_, kind == InnerJoin ? edge.FDs : TFDSet{}, edge.IsReversed, AllowBothSides_};
    }

    // Each distinct registered key pair on a crossing edge gives a possible
    // exchange. All choices enforce the same ON predicates, so every inner
    // join choice inherits the FDs from all those edges, even on a cycle.
    template <class TCut, class F>
    void Bind(const TCut& cut, TJoinImplementation implementation, F visit) const {
        const auto algo = implementation.Algo;
        auto rule = Bind(cut.Edge(), algo);
        if (cut.Size() == 1) {
            visit(rule);
            return;
        }

        if (cut.Edge().JoinKind == InnerJoin) {
            for (size_t i = 1; i < cut.Size(); ++i) {
                rule.FDs |= cut.Edge(i).FDs;
            }
        }
        visit(rule);
        if (!rule.Left.Partitioned) {
            return;
        }

        for (size_t i = 1; i < cut.Size(); ++i) {
            const auto& edge = cut.Edge(i);
            // Without a registered ordering the executor falls back to
            // the operator's own keys, which we already considered.
            if (edge.LeftJoinKeysShuffleOrderingIdx < 0 || edge.RightJoinKeysShuffleOrderingIdx < 0) {
                continue;
            }
            auto sameKey = [&](const auto& other) {
                return edge.LeftJoinKeysShuffleOrderingIdx == other.LeftJoinKeysShuffleOrderingIdx &&
                       edge.RightJoinKeysShuffleOrderingIdx == other.RightJoinKeysShuffleOrderingIdx;
            };
            size_t j = 0;
            while (j < i && !sameKey(cut.Edge(j))) {
                ++j;
            }
            if (j == i) {
                auto alternate = Bind(edge, algo);
                alternate.FDs = rule.FDs;
                alternate.Alternative = true;
                visit(alternate);
            }
        }
    }

    // Above the distribution search cutoff, choose the fewest bytes to
    // shuffle at each fixed join. Keep the classical order, algorithms and
    // estimated costs. Parents see the layout delivered by this choice.
    template <class TCut>
    void ChooseForFixedJoin(const TCut& cut, TJoinOptimizerNodeInternal& join,
                            const TStats& left, const TStats& right) const {
        const auto lhs = Seed(left);
        const auto rhs = Seed(right);
        double best = std::numeric_limits<double>::infinity();
        Bind(cut, join.Implementation, [&](const auto& rule) {
            for (const auto& actions : rule.Choices(lhs, rhs, {})) {
                const double bytes = (actions.ShuffleLeft ? left.ByteSize : 0.) +
                                     (actions.ShuffleRight ? right.ByteSize : 0.);
                if (bytes < best) {
                    best = bytes;
                    rule.Deliver(join.Stats, lhs, rhs, actions);
                    actions.Apply(join);
                }
            }
        });
        if (join.StatsBeforeFilter) {
            join.StatsBeforeFilter->LogicalOrderings = join.Stats.LogicalOrderings;
        }
    }

private:
    const TOrderingsStateMachine& FSM_;
    bool AllowBothSides_;
};

} // namespace NKikimr::NKqp
