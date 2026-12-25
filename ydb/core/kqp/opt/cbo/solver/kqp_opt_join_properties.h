#pragma once

#include "kqp_opt_join_tree_node.h"

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <functional>
#include <tuple>

namespace NKikimr::NKqp {

using TJoinPlan = std::shared_ptr<IBaseOptimizerNode>;

// The provider prices these actions and Apply records them on the plan.
// A present key requests an exchange, even when its value is NoOrdering
// (use the join keys). An absent key costs no exchange on that side.
struct TJoinActions {
    std::optional<i64> ShuffleLeft;
    std::optional<i64> ShuffleRight;
    // Distinguish an explicit decision to reuse both inputs from classical
    // search, which leaves the node's default shuffle keys in place.
    bool HasShuffleDecision = false;
    bool Alternative = false;

    void Apply(TJoinOptimizerNodeInternal& node) const {
        if (HasShuffleDecision) {
            node.ShuffleLeftSideByOrderingIdx = ShuffleLeft.value_or(TJoinOptimizerNodeInternal::DontShuffle);
            node.ShuffleRightSideByOrderingIdx = ShuffleRight.value_or(TJoinOptimizerNodeInternal::DontShuffle);
        }
    }
};

// Each property owns its state. Key by the property type so two properties
// can both use a bool or an integer without sharing storage.
template <class... TProperties>
class TJoinStates {
    template <class P>
    struct TSlot {
        typename P::TState Value;
    };

public:
    explicit TJoinStates(typename TProperties::TState... values)
        : Slots_(TSlot<TProperties>{std::move(values)}...)
    {}

    template <class P>
    const auto& Get() const {
        return std::get<TSlot<P>>(Slots_).Value;
    }

    bool Covers(const TJoinStates& other, const auto&... requirements) const {
        return (requirements.Covers(Get<TProperties>(), other.Get<TProperties>()) && ...);
    }

    bool Matches(const auto&... inputs) const {
        return (inputs.Accepts(Get<TProperties>()) && ...);
    }

    // Each rule extends the actions chosen so far. Returning no choices
    // rejects the pair for this branch. Only complete choices reach costing.
    template <size_t I = 0, class F, class... TRules>
    static void ForEachChoice(const TJoinStates& left, const TJoinStates& right, const TJoinActions& actions,
                              F& visit, const TRules&... rules) {
        if constexpr (I == sizeof...(TRules)) {
            visit(actions);
        } else {
            const auto& rule = std::get<I>(std::tie(rules...));
            for (const auto& next : rule.Choices(std::get<I>(left.Slots_).Value, std::get<I>(right.Slots_).Value, actions)) {
                ForEachChoice<I + 1>(left, right, next, visit, rules...);
            }
        }
    }

private:
    std::tuple<TSlot<TProperties>...> Slots_;
};

// A frontier generalizes System R's "interesting orders" (Selinger et al.,
// SIGMOD 1979). A plan can be more expensive locally and still save work
// at the parent. For example, if AB costs 170 as a map join or 180 when
// partitioned on B.y, keep both. Reusing B.y can save an 80-row exchange.
//
// A dominates B if A ranks at least as well and every tracked property
// lets a future consumer of B use A at no extra cost (Covers). Rank by
// cost, then prefer default keys, then the first plan seen.
template <class... TProperties>
class TJoinFrontier {
    using TRank = std::pair<double, bool>;

public:
    using TStates = TJoinStates<TProperties...>;

    struct TEntry {
        TJoinPlan Plan;
        TStates States;
        bool Alternative;

        TRank Rank() const {
            return {Plan->Stats.Cost, Alternative};
        }
    };

    void Seed(const TJoinPlan& leaf, const TProperties&... properties) {
        Plans_.push_back({leaf, TStates{properties.Seed(leaf->Stats)...}, false});
    }

    bool Empty() const {
        return Plans_.empty();
    }

    const TJoinPlan& OnlyPlan() const {
        Y_ASSERT(Plans_.size() == 1);
        return Plans_.front().Plan;
    }

    template <class TMake>
    Y_FORCE_INLINE void Insert(double cost, bool alternative, TStates states, bool root, TMake make, const TProperties&... properties) {
        const TRank rank{cost, alternative};
        // The root has no parent requirements. Any constraint on the final
        // join must already have been checked before insertion.
        if (root || sizeof...(TProperties) == 0) {
            if (Plans_.empty()) {
                Plans_.push_back({make(), std::move(states), alternative});
            } else if (rank < Plans_.front().Rank()) {
                Plans_.front() = {make(), std::move(states), alternative};
            }
            return;
        }
        if (Admit(Plans_, rank,
                [&](const TEntry& e) { return e.States.Covers(states, properties...); },
                [&](const TEntry& e) { return states.Covers(e.States, properties...); })) {
            Plans_.push_back({make(), std::move(states), alternative});
        }
    }

    // Reject unsuitable inputs with Accepts before pairing. Project uses the
    // bound input's Covers to ignore differences invisible to this operator.
    // A map join can ignore build-side partitioning even if a different parent
    // could reuse it. These views borrow entries and leave both groups intact.
    template <class F, class... TRules>
    static Y_FORCE_INLINE void ForEachPair(const TJoinFrontier& left, const TJoinFrontier& right, F visit, const TRules&... rules) {
        if (sizeof...(rules) == 0 || (left.Plans_.size() == 1 && right.Plans_.size() == 1)) {
            const auto& a = left.Plans_.front();
            const auto& b = right.Plans_.front();
            if (a.States.Matches(rules.Left...) && b.States.Matches(rules.Right...)) {
                visit(a, b);
            }
            return;
        }
        TView lhs, rhs;
        left.Project(lhs, rules.Left...);
        if (lhs.empty()) {
            return;
        }
        right.Project(rhs, rules.Right...);
        for (const TEntry& a : lhs) {
            for (const TEntry& b : rhs) {
                visit(a, b);
            }
        }
    }

private:
    using TView = TStackVec<std::reference_wrapper<const TEntry>, 8>;

    // Equal ranks favor the earlier plan. An existing entry can reject a
    // tie, but a new entry needs a strictly better rank to evict it.
    static Y_FORCE_INLINE bool Admit(auto& plans, TRank rank, auto coveredBy, auto covers) {
        for (const TEntry& entry : plans) {
            if (entry.Rank() <= rank && coveredBy(entry)) {
                return false;
            }
        }
        auto dominated = [&](const TEntry& entry) {
            return rank < entry.Rank() && covers(entry);
        };
        plans.erase(std::remove_if(plans.begin(), plans.end(), dominated), plans.end());
        return true;
    }

    void Project(TView& result, const auto&... inputs) const {
        auto covers = [&](const TEntry& lhs, const TEntry& rhs) {
            // Even when the input properties agree, a different size estimate
            // can change the join cost or cross the provider's map join limit.
            const auto& a = lhs.Plan->Stats;
            const auto& b = rhs.Plan->Stats;
            return a.Nrows == b.Nrows && a.ByteSize == b.ByteSize && a.Ncols == b.Ncols &&
                a.Selectivity == b.Selectivity && a.Type == b.Type && a.JoinDepth == b.JoinDepth &&
                a.KeyColumns == b.KeyColumns && a.ColumnStatistics == b.ColumnStatistics &&
                a.StorageType == b.StorageType && a.Specific == b.Specific &&
                lhs.States.Covers(rhs.States, inputs...);
        };
        for (const auto& entry : Plans_) {
            if (!entry.States.Matches(inputs...)) {
                continue;
            }
            if (Admit(result, entry.Rank(),
                    [&](const TEntry& e) { return covers(e, entry); },
                    [&](const TEntry& e) { return covers(entry, e); })) {
                result.push_back(entry);
            }
        }
    }

    TStackVec<TEntry, 1> Plans_;
};

} // namespace NKikimr::NKqp
