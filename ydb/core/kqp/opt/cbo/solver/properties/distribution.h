#pragma once

#include "../kqp_opt_join_properties.h"

namespace NKikimr::NKqp {

class TDistributionProperty {
    using TStats = TOptimizerStatistics;
    using TState = TOrderingsStateMachine::TLogicalOrderings;
    using TFDSet = TOrderingsStateMachine::TFDSet;

    static bool CoversState(TState a, TState b) {
        // A later equality can activate an FD even if it is unused at this join.
        return (a.GetFDs() & b.GetFDs()) == b.GetFDs() &&
            (!b.HasState() || (a.GetShuffleHashFuncArgsCount() == b.GetShuffleHashFuncArgsCount() && b.IsSubsetOf(a)));
    }

public:
    explicit TDistributionProperty(const TOrderingsStateMachine& fsm, bool allowBothSides = false)
        : FSM_(fsm)
        , AllowBothSides_(allowBothSides)
    {}

    bool Covers(const TStats& a, const TStats& b) const {
        return CoversState(a.LogicalOrderings, b.LogicalOrderings);
    }

    struct TInput {
        i64 Key;
        i64 Arity;
        bool Partitioned;
        bool Preserve;
        bool UseFDs;

        bool Compatible(TState state) const {
            return state.GetShuffleHashFuncArgsCount() == Arity && state.ContainsShuffle(Key);
        }

        bool Covers(const TStats& a, const TStats& b) const {
            auto lhs = a.LogicalOrderings;
            auto rhs = b.LogicalOrderings;
            if (Preserve && !Partitioned) {
                return CoversState(lhs, rhs);
            }
            return (!UseFDs || (lhs.GetFDs() & rhs.GetFDs()) == rhs.GetFDs()) &&
                (!Partitioned || !Compatible(rhs) || (Compatible(lhs) && (!Preserve || CoversState(lhs, rhs))));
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

        TStackVec<TJoinActions, 2> Choices(const TStats& left, const TStats& right, TJoinActions actions) const {
            actions.Alternative |= Alternative;
            TStackVec<TJoinActions, 2> result;
            if (Left.Partitioned) {
                actions.HasShuffleDecision = true;
                if (!Left.Compatible(left.LogicalOrderings)) {
                    actions.ShuffleLeft = Left.Key;
                }
                if (!Right.Compatible(right.LogicalOrderings)) {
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

        void Deliver(TStats& out, const TStats& left, const TStats& right, const TJoinActions& actions) const {
            auto state = FSM.CreateState();
            auto lhs = left.LogicalOrderings;
            auto rhs = right.LogicalOrderings;
            // On inner joins either side describes the same partition. Retain
            // the actual input state when reusing one. For two exchanges use
            // the graph's original key, independent of physical orientation.
            if (Left.Preserve && !actions.ShuffleLeft) {
                state = lhs;
            } else if (Right.Preserve && !actions.ShuffleRight) {
                state = rhs;
            } else if (Left.Preserve && (!Right.Preserve || !Reversed)) {
                state.SetOrdering(Left.Key);
            } else if (Right.Preserve) {
                state.SetOrdering(Right.Key);
            }
            auto fds = FDs;
            if (Left.UseFDs) {
                fds |= lhs.GetFDs();
            }
            if (Right.UseFDs) {
                fds |= rhs.GetFDs();
            }
            state.InduceNewOrderings(fds);
            out.LogicalOrderings = state;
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
