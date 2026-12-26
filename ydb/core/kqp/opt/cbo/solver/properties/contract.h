#pragma once

#include "../kqp_opt_join_tree_node.h"

#include <concepts>
#include <ranges>

namespace NKikimr::NKqp {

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

// A bound rule can reject a child before pairing (Accepts). Here Covers(a, b)
// only promises that a can replace b for this input of this algorithm.
// For example, a map join can ignore the build side's partitioning.
template <class TInput, class TState>
concept CJoinInput = requires(const TInput& input, const TState& a, const TState& b) {
    { input.Accepts(a) } -> std::same_as<bool>;
    { input.Covers(a, b) } -> std::same_as<bool>;
};

template <class TRange>
concept CJoinChoices = std::ranges::input_range<TRange> &&
    std::same_as<std::ranges::range_value_t<TRange>, TJoinActions>;

// Choices extends the actions selected by earlier rules. An empty range
// rejects this pair. Deliver sees all actions and returns the output state.
template <class TRule, class TState>
concept CJoinRule = requires(const TRule& rule, const TState& left, const TState& right,
                             const TJoinActions& actions, TOptimizerStatistics& output) {
    { rule.Left } -> CJoinInput<TState>;
    { rule.Right } -> CJoinInput<TState>;
    { rule.Choices(left, right, actions) } -> CJoinChoices;
    { rule.Deliver(output, left, right, actions) } -> std::same_as<TState>;
};

// Seed initializes a leaf. At the group level Covers(a, b) must hold for
// every future consumer of b, at no extra cost. Bind visits zero or more
// rules synchronously for one oriented cut and one join algorithm.
template <class TProperty, class TOrientation>
concept CJoinProperty = requires(const TProperty& property, const TOptimizerStatistics& leaf,
                                 const typename TProperty::TState& a, const typename TProperty::TState& b,
                                 const TOrientation& inputs, EJoinAlgoType algo) {
    { property.Seed(leaf) } -> std::same_as<typename TProperty::TState>;
    { property.Covers(a, b) } -> std::same_as<bool>;
    { property.Bind(inputs, algo, [](const CJoinRule<typename TProperty::TState> auto&) {}) } -> std::same_as<void>;
};

} // namespace NKikimr::NKqp
