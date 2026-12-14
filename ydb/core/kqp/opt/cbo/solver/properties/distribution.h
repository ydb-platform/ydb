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

    // Condition completion adds every crossing inner equality. Using just
    // the witness would make the FD set depend on the spanning tree chosen
    // by DPHyp, producing many interchangeable states on a clique.
    template <class TGraph, class TNodeSet>
    TDistributionProperty ForCut(TGraph& graph, const TNodeSet& left, const TNodeSet& right) const {
        TDistributionProperty result(FSM_, AllowBothSides_);
        // On a tree the witness is the only crossing edge.
        if (graph.GetEdges().size() == 2 * (graph.GetNodes().size() - 1)) {
            return result;
        }
        for (const auto& edge : graph.GetEdges()) {
            if (edge.JoinKind == InnerJoin && edge.Bridges(left, right)) {
                result.FDs_ |= edge.FDs;
            }
        }
        return result;
    }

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
                (!Partitioned || Compatible(lhs) == Compatible(rhs));
        }
    };

    struct TRule {
        TInput Left;
        TInput Right;
        const TOrderingsStateMachine& FSM;
        TFDSet FDs;
        bool AllowBothSides;

        void Enforce(TJoinActions& actions, const TStats& left, const TStats& right) const {
            if (!Left.Partitioned) {
                return;
            }
            actions.HasShuffleDecision = true;
            bool reuseLeft = Left.Compatible(left.LogicalOrderings);
            bool reuseRight = Right.Compatible(right.LogicalOrderings);
            // If execution requires at least one exchange, shuffle the smaller input.
            if (!AllowBothSides && reuseLeft && reuseRight) {
                reuseLeft = left.ByteSize >= right.ByteSize;
                reuseRight = !reuseLeft;
            }
            if (!reuseLeft) {
                actions.ShuffleLeft = Left.Key;
            }
            if (!reuseRight) {
                actions.ShuffleRight = Right.Key;
            }
        }

        void Deliver(TStats& out, const TStats& left, const TStats& right, const TJoinActions&) const {
            auto state = FSM.CreateState();
            auto lhs = left.LogicalOrderings;
            auto rhs = right.LogicalOrderings;
            if (Left.Preserve) {
                state = Left.Partitioned ? FSM.CreateState(Left.Key) : lhs;
            } else if (Right.Preserve) {
                state = Right.Partitioned ? FSM.CreateState(Right.Key) : rhs;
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
            .Preserve = (right && partitioned) || ((right || both) && probeRight),
            .UseFDs = right || both};
        return {lhs, rhs, FSM_, kind == InnerJoin ? edge.FDs | FDs_ : TFDSet{}, AllowBothSides_};
    }

private:
    const TOrderingsStateMachine& FSM_;
    bool AllowBothSides_;
    TFDSet FDs_;
};

} // namespace NKikimr::NKqp
