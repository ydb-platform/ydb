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
    bool Alternative = false;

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

// A covers B when every consumer of B can use A. Break cost ties in
// favor of the default implementation, then by discovery order.
class TJoinFrontier {
    struct TEntry {
        TJoinPlan Plan;
        bool Alternative;

        auto Rank() const {
            return std::pair{Plan->Stats.Cost, Alternative};
        }
    };

public:
    template <class TMake>
    Y_FORCE_INLINE void KeepCheapest(double cost, bool alternative, TMake make) {
        if (Plans_.empty()) {
            Plans_.push_back({make(), alternative});
        } else if (std::pair{cost, alternative} < Plans_.front().Rank()) {
            Plans_.front() = {make(), alternative};
        }
    }

    template <class TCovers, class TMake>
    void Insert(const TOptimizerStatistics& candidate, bool alternative, TCovers covers, TMake make) {
        const auto rank = std::pair{candidate.Cost, alternative};
        for (const auto& entry : Plans_) {
            if (entry.Rank() <= rank && covers(entry.Plan->Stats, candidate)) {
                return;
            }
        }
        auto dominated = [&](const TEntry& entry) {
            return rank < entry.Rank() && covers(candidate, entry.Plan->Stats);
        };
        // Preserve the discovery order among survivors.
        Plans_.erase(std::remove_if(Plans_.begin(), Plans_.end(), dominated), Plans_.end());
        Plans_.push_back({make(), alternative});
    }

    void Seed(const TJoinPlan& leaf) {
        Plans_.push_back({leaf, false});
    }

    bool Empty() const {
        return Plans_.empty();
    }

    const TJoinPlan& OnlyPlan() const {
        Y_ASSERT(Plans_.size() == 1);
        return Plans_.front().Plan;
    }

    // Before pairing inputs, discard differences this operator cannot see.
    // For example, a map join ignores the build side's partitioning.
    template <class F, class... TRules>
    static Y_FORCE_INLINE void ForEachPair(const TJoinFrontier& left, const TJoinFrontier& right, F visit, const TRules&... rules) {
        auto pair = [&](const TEntry& a, const TEntry& b) {
            visit(a.Plan, b.Plan, a.Alternative || b.Alternative);
        };
        if (sizeof...(rules) == 0 || (left.Plans_.size() == 1 && right.Plans_.size() == 1)) {
            pair(left.Plans_.front(), right.Plans_.front());
            return;
        }

        TJoinFrontier lhs, rhs;
        const auto& l = left.Project(lhs, rules.Left...);
        const auto& r = right.Project(rhs, rules.Right...);
        for (const auto& a : l.Plans_) {
            for (const auto& b : r.Plans_) {
                pair(a, b);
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
        for (const auto& entry : Plans_) {
            result.Insert(entry.Plan->Stats, entry.Alternative, covers, [&] { return entry.Plan; });
        }
        return result;
    }

    TStackVec<TEntry, 1> Plans_;
};

} // namespace NKikimr::NKqp
