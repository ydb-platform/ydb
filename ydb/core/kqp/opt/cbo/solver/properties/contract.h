#pragma once

#include "../kqp_opt_join_actions.h"

#include <concepts>
#include <ranges>

namespace NKikimr::NKqp {

// A property instance holds search-wide configuration. Its TState describes
// one plan on a frontier. Each call to Bind supplies rules for one oriented
// cut and implementation, before either child plan has been chosen.
//
// For example, a grace join on A.x = C.x AND B.y = C.y can bind one rule
// for hashing on x and another for y. Each rule has its own pair of input
// requirements. Both enforce the same predicates.

// A bound rule can reject a child before pairing (Accepts). Here Covers(a, b)
// only promises that a can replace b for this input of this implementation.
// For example, a map join can ignore the build side's partitioning.
template <class TInput, class TState>
concept CJoinInput = requires(const TInput& input, const TState& a, const TState& b) {
    { input.Accepts(a) } -> std::same_as<bool>;
    { input.Covers(a, b) } -> std::same_as<bool>;
};

template <class TRange>
concept CJoinChoices = std::ranges::input_range<TRange> &&
    std::same_as<std::ranges::range_value_t<TRange>, TJoinActions>;

// For a particular pair of child plans, Choices extends the actions selected
// by earlier rules. An empty range rejects the pair. Deliver sees the complete
// action set for one candidate and computes the state its parent can use.
// A sole property may optionally Prune(choices, left, right) before costing
// if a cheaper action guarantees at least the same output state.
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
// rules synchronously for one oriented cut and one join implementation.
template <class TProperty, class TOrientation>
concept CJoinProperty = requires(const TProperty& property, const TOptimizerStatistics& leaf,
                                 const typename TProperty::TState& a, const typename TProperty::TState& b,
                                 const TOrientation& inputs, TJoinImplementation impl) {
    { property.Seed(leaf) } -> std::same_as<typename TProperty::TState>;
    { property.Covers(a, b) } -> std::same_as<bool>;
    { property.Bind(inputs, impl, [](const CJoinRule<typename TProperty::TState> auto&) {}) } -> std::same_as<void>;
};

} // namespace NKikimr::NKqp
