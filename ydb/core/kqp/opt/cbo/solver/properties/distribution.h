#pragma once

#include "contract.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <array>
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
    using TLayout = TOrderingsStateMachine::TLogicalOrderings;
    using TFDSet = TOrderingsStateMachine::TFDSet;

public:
    // Cache the facts used in repeated dominance tests when the plan is built.
    struct TState {
        TLayout Orderings;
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
        i64 ExchangeKey;
        TFDSet FDs;
        bool AllowBothSides;
        size_t Edge = 0;

        static constexpr size_t Placements = 4;
        using TChoices = TStackOnlyVec<TJoinActions, Placements>;

        TChoices Choices(const TState& left, const TState& right, TJoinActions actions) const {
            actions.Alternative |= Edge != 0;
            TChoices result;
            if (!Left.Partitioned) {
                result.push_back(actions);
                return result;
            }
            auto offer = [&](bool shuffleLeft, bool shuffleRight) {
                actions.Exchange = TJoinExchange{Edge, shuffleLeft, shuffleRight};
                result.push_back(actions);
            };

            // Prefer reuse on cost ties. When only one exchange is needed,
            // offer the smaller input by bytes first but price both placements.
            const bool reuseLeft = Left.Compatible(left);
            const bool reuseRight = Right.Compatible(right);
            if (reuseLeft && reuseRight) {
                if (AllowBothSides) {
                    offer(false, false);
                }
                const bool leftFirst = left.ByteSize < right.ByteSize;
                offer(leftFirst, !leftFirst);
                offer(!leftFirst, leftFirst);
            } else if (reuseLeft || reuseRight) {
                offer(!reuseLeft, !reuseRight);
            }

            // Always allow the original two exchanges. The ordering machine
            // may lack the equality A.x = B.y. Reusing B.y can then lose an
            // A.x layout that would save a much larger exchange at the parent.
            offer(true, true);
            return result;
        }

        // All placements inherit the same FDs. Exchanges have nonnegative
        // cost, so a subset of the moves is no more expensive. A left-only
        // and a right-only exchange are incomparable until costing.
        void Prune(TChoices& choices, const TState& left, const TState& right) const {
            if (choices.size() == 1) {
                return;
            }
            std::array<TLayout, Placements> layouts;
            size_t kept = 0;
            for (const auto& action : choices) {
                auto layout = OutputLayout(left, right, action);
                bool dominated = false;
                for (size_t i = 0; i < kept; ++i) {
                    if ((choices[i].ShuffleLeft() && !action.ShuffleLeft()) ||
                        (choices[i].ShuffleRight() && !action.ShuffleRight())) {
                        continue;
                    }
                    if (!layout.HasState() || (layout.GetShuffleHashFuncArgsCount() == layouts[i].GetShuffleHashFuncArgsCount() &&
                                               layout.IsSubsetOf(layouts[i]))) {
                        dominated = true;
                        break;
                    }
                }
                if (!dominated) {
                    choices[kept] = action;
                    layouts[kept++] = layout;
                }
            }
            choices.erase(choices.begin() + kept, choices.end());
        }

        TState Deliver(TStats& out, const TState& left, const TState& right, const TJoinActions& actions) const {
            out.LogicalOrderings = OutputLayout(left, right, actions);
            return TState(out);
        }

    private:
        TLayout OutputLayout(const TState& left, const TState& right, const TJoinActions& actions) const {
            // Retain a preserved input's state even when the machine lacks
            // the join equality. For an inner join, prefer the physical left
            // input if both are reused.
            TLayout state;
            if (Left.Preserve && !actions.ShuffleLeft()) {
                state = left.Orderings;
            } else if (Right.Preserve && !actions.ShuffleRight()) {
                state = right.Orderings;
            } else {
                state = FSM.CreateState(ExchangeKey);
            }
            auto fds = FDs;
            if (Left.UseFDs) {
                fds |= left.FDs;
            }
            if (Right.UseFDs) {
                fds |= right.FDs;
            }
            state.InduceNewOrderings(fds);
            return state;
        }
    };

    template <class TEdge>
    TRule Bind(const TEdge& edge, EJoinAlgoType algo) const {
        const auto kind = edge.JoinKind;
        const bool partitioned = TJoinExchange::IsPartitioned(kind, algo);
        const bool right = kind == RightJoin || kind == RightOnly || kind == RightSemi;
        const bool full = kind == OuterJoin || kind == Exclusion;
        const bool both = kind == InnerJoin || kind == Cross;
        const bool probeLeft = kind == Cross || algo == EJoinAlgoType::MapJoin || algo == EJoinAlgoType::LookupJoin;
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

        // After two exchanges prefer a registered output key. Break ties in
        // the original edge direction, independent of join orientation.
        const auto leftKey = lhs.Preserve ? lhs.Key : -1;
        const auto rightKey = rhs.Preserve ? rhs.Key : -1;
        const bool useLeft = rightKey < 0 || (leftKey >= 0 && !edge.IsReversed);
        return {lhs, rhs, FSM_, useLeft ? leftKey : rightKey,
                kind == InnerJoin ? edge.FDs : TFDSet{}, AllowBothSides_};
    }

    // Each distinct registered key pair on a crossing edge gives a possible
    // exchange. All choices enforce the same ON predicates, so every inner
    // join choice inherits the FDs from all those edges, even on a cycle.
    template <class TCut, class F>
    void Bind(const TCut& cut, TJoinImplementation implementation, F visit) const {
        const auto algo = implementation.Algo;
        auto rule = Bind(cut.PrimaryEdge(), algo);
        if (cut.EdgeCount() == 1) {
            visit(rule);
            return;
        }

        if (cut.PrimaryEdge().JoinKind == InnerJoin) {
            for (size_t i = 1; i < cut.EdgeCount(); ++i) {
                rule.FDs |= cut.Edge(i).FDs;
            }
        }
        visit(rule);
        if (!rule.Left.Partitioned) {
            return;
        }

        for (size_t i = 1; i < cut.EdgeCount(); ++i) {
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
                alternate.Edge = i;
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
                const double bytes = (actions.ShuffleLeft() ? left.ByteSize : 0.) +
                                     (actions.ShuffleRight() ? right.ByteSize : 0.);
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
