#pragma once

#include "../kqp_opt_join_properties.h"

namespace NKikimr::NKqp {

class TDistributionProperty {
    using TStats = TOptimizerStatistics;
    using TFDSet = TOrderingsStateMachine::TFDSet;

public:
    // These queries recur for each consumer of a plan. Read the ordering
    // machine once when producing the state, outside the dominance loops.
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

        bool Compatible(const TState& state) const {
            auto orderings = state.Orderings;
            return state.Arity == Arity && orderings.ContainsShuffle(Key);
        }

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
                // Some execution paths require an exchange even when both inputs match.
                // Keep the byte heuristic first for ties and the post-pass.
                // Either side may be cheaper according to the provider.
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
            // On inner joins either side describes the same partition. Retain
            // the actual input state when reusing one. For two exchanges
            // prefer the original key when both orderings are registered.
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
        const auto kind = edge.JoinKind;
        const bool partitioned = algo == EJoinAlgoType::GraceJoin || algo == EJoinAlgoType::ReverseBlockJoin;
        const bool right = kind == RightJoin || kind == RightOnly || kind == RightSemi;
        const bool full = kind == OuterJoin || kind == Exclusion;
        const bool both = kind == InnerJoin || kind == Cross;
        const bool probeLeft = kind == Cross || algo == EJoinAlgoType::MapJoin || algo == EJoinAlgoType::LookupJoin;
        const bool probeRight = algo == EJoinAlgoType::LookupJoinReverse;

        // A null-extended side cannot guarantee a partition of the output.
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

    // Bind before input projection. A plan that matches one exchange key
    // can be discarded for a different key, without pairing every child
    // with every other child for every partitioning.
    template <class TCut, class F>
    void Bind(const TCut& cut, EJoinAlgoType algo, F visit) const {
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

private:
    const TOrderingsStateMachine& FSM_;
    bool AllowBothSides_;
};

} // namespace NKikimr::NKqp
