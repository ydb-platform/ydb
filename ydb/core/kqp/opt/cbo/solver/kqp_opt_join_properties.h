#pragma once

#include "kqp_opt_join_tree_node.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

namespace NKikimr::NKqp {

using TJoinPlan = std::shared_ptr<IBaseOptimizerNode>;

// Physical work requested by properties. Costing and plan construction must
// agree even when a shuffle key has no entry in the orderings state machine.
struct TJoinActions {
    // With distribution tracking, two empty keys mean reuse both inputs.
    // Without it, leave the node's default exchange keys in place.
    bool HasShuffleDecision = false;
    std::optional<i64> ShuffleLeft;
    std::optional<i64> ShuffleRight;

    // Each rule can reject this partial implementation, extend it once, or
    // offer alternatives. Only complete implementations reach the provider.
    template <class F>
    void ForEach(const TOptimizerStatistics&, const TOptimizerStatistics&, F& visit) const {
        visit(*this);
    }

    template <class F, class TRule, class... TRest>
    void ForEach(const TOptimizerStatistics& left, const TOptimizerStatistics& right, F& visit,
                 const TRule& rule, const TRest&... rest) const {
        for (const auto& next : rule.Choices(left, right, *this)) {
            next.ForEach(left, right, visit, rest...);
        }
    }

    void Apply(TJoinOptimizerNodeInternal& node) const {
        if (HasShuffleDecision) {
            node.ShuffleLeftSideByOrderingIdx = ShuffleLeft.value_or(TJoinOptimizerNodeInternal::DontShuffle);
            node.ShuffleRightSideByOrderingIdx = ShuffleRight.value_or(TJoinOptimizerNodeInternal::DontShuffle);
        }
    }
};

// A covers B when every consumer of B can use A. Rank by cost, then by
// discovery order. An earlier plan wins a tie wherever both can be used.
class TJoinFrontier {
public:
    template <class TMake>
    Y_FORCE_INLINE void KeepCheapest(double cost, TMake make) {
        if (Plans_.empty()) {
            Plans_.push_back(make());
        } else if (cost < Plans_.front()->Stats.Cost) {
            Plans_.front() = make();
        }
    }

    template <class TCovers, class TMake>
    void Insert(const TOptimizerStatistics& candidate, TCovers covers, TMake make) {
        for (const auto& plan : Plans_) {
            if (plan->Stats.Cost <= candidate.Cost && covers(plan->Stats, candidate)) {
                return;
            }
        }
        auto dominated = [&](const TJoinPlan& plan) {
            return candidate.Cost < plan->Stats.Cost && covers(candidate, plan->Stats);
        };
        // Preserve the discovery order among survivors.
        Plans_.erase(std::remove_if(Plans_.begin(), Plans_.end(), dominated), Plans_.end());
        Plans_.push_back(make());
    }

    void Seed(const TJoinPlan& leaf) {
        Plans_.push_back(leaf);
    }

    bool Empty() const {
        return Plans_.empty();
    }

    const TJoinPlan& OnlyPlan() const {
        Y_ASSERT(Plans_.size() == 1);
        return Plans_.front();
    }

    // Before pairing inputs, discard differences this operator cannot see.
    // For example, a map join ignores the build side's partitioning.
    template <class F, class... TRules>
    static Y_FORCE_INLINE void ForEachPair(const TJoinFrontier& left, const TJoinFrontier& right, F visit, const TRules&... rules) {
        if (sizeof...(rules) == 0 || (left.Plans_.size() == 1 && right.Plans_.size() == 1)) {
            visit(left.OnlyPlan(), right.OnlyPlan(), rules...);
            return;
        }

        TJoinFrontier lhs, rhs;
        const auto& l = left.Project(lhs, rules.Left...);
        const auto& r = right.Project(rhs, rules.Right...);
        for (const auto& a : l.Plans_) {
            for (const auto& b : r.Plans_) {
                visit(a, b, rules...);
            }
        }
    }

private:
    template <class... TInputs>
    const TJoinFrontier& Project(TJoinFrontier& result, const TInputs&... inputs) const {
        if (Plans_.size() == 1) {
            return *this;
        }
        auto covers = [&](const TOptimizerStatistics& a, const TOptimizerStatistics& b) {
            // Different estimates can change both applicability and join cost.
            return a.Nrows == b.Nrows && a.ByteSize == b.ByteSize && a.Ncols == b.Ncols &&
                a.Selectivity == b.Selectivity && a.Type == b.Type && a.JoinDepth == b.JoinDepth &&
                a.KeyColumns == b.KeyColumns && a.ColumnStatistics == b.ColumnStatistics &&
                a.StorageType == b.StorageType && a.Specific == b.Specific &&
                (inputs.Covers(a, b) && ...);
        };
        for (const auto& plan : Plans_) {
            result.Insert(plan->Stats, covers, [&] { return plan; });
        }
        return result;
    }

    TStackVec<TJoinPlan, 1> Plans_;
};

} // namespace NKikimr::NKqp
