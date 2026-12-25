#pragma once

#include "kqp_opt_dphyp_solver.h"
#include "kqp_opt_join_cut.h"
#include "kqp_opt_join_properties.h"

#include <chrono>
#include <concepts>
#include <tuple>

namespace NKikimr::NKqp {

// Plan selection in DPHyp (EmitCsgCmp in "Dynamic Programming Strikes Back", Section 3.5).
// Memo_[S] holds the alternatives for one relation set S. For each cut of S,
// Join tries the legal orientations and implementations against the two child groups.
// With no properties the same search keeps just the cheapest plan for S.
//
// Each property seeds the leaves (Seed) and compares plans for all future
// consumers (Covers). Bind supplies rules for one oriented cut and implementation.
// A rule filters each input before pairing, offers actions for a pair (Choices)
// and derives the output state (Deliver). See TDistributionProperty.
template <class TNodeSet, class... TProperties>
class TPropertyJoinSolver {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;
    using TOrientation = typename TJoinCut<TNodeSet>::TOrientation;
    using TFrontier = TJoinFrontier<TProperties...>;
    using TEntry = typename TFrontier::TEntry;
    using TStates = typename TFrontier::TStates;
    using TClock = std::chrono::steady_clock;

    struct THints {
        TCardinalityHints::TCardinalityHint* Rows = nullptr;
        TCardinalityHints::TCardinalityHint* Bytes = nullptr;
        TJoinAlgoHints::TJoinAlgoHint* Algorithm = nullptr;

        void Apply(TOptimizerStatistics& stats) const {
            if (Rows) {
                stats.Nrows = Rows->ApplyHint(stats.Nrows);
            }
            if (Bytes) {
                stats.ByteSize = Bytes->ApplyHint(stats.ByteSize);
            }
        }
    };

    struct TGroup {
        TFrontier Plans;
        TDynBitMap Incident;
    };

    struct TJoinContext {
        TFrontier& Output;
        THints Hints;
        bool Root;
        TJoinKeys Keys;
        std::optional<double> FilterSelectivity;
    };

public:
    TPropertyJoinSolver(TGraph& graph, IProviderContext& provider, std::chrono::milliseconds timeout, TProperties... properties)
        : Graph_(graph)
        , Provider_(provider)
        , Timeout_(timeout)
        , Properties_(std::move(properties)...)
    {}

    std::shared_ptr<TJoinOptimizerNodeInternal> Solve(const TOptimizerHints& hints = {}) {
        Deadline_ = TClock::now() + Timeout_;
        for (auto& h : hints.CardinalityHints->Hints) {
            Hints_[Graph_.GetNodesByRelNames(h.JoinLabels)].Rows = &h;
        }
        for (auto& h : hints.BytesHints->Hints) {
            Hints_[Graph_.GetNodesByRelNames(h.JoinLabels)].Bytes = &h;
        }
        for (auto& h : hints.JoinAlgoHints->Hints) {
            Hints_[Graph_.GetNodesByRelNames(h.JoinLabels)].Algorithm = &h;
        }

        const size_t count = Graph_.GetNodes().size();
        Memo_.reserve(count * (count + 1) / 2); // Number of connected sets on a path.
        for (size_t i = count; i-- > 0;) {
            TNodeSet set;
            set.set(i);
            Root_.set(i);
            const auto& leaf = Graph_.GetNodes()[i].RelationOptimizerNode;
            GetHints(set).Apply(leaf->Stats);
            Memo_[set].Plans.Seed(leaf, std::get<TProperties>(Properties_)...);
        }
        // Index original edge IDs, since one edge can carry several equalities.
        // Union gives the edges incident to a group. Intersection gives the
        // candidates touching both children of a cut.
        const auto& edges = Graph_.GetEdges();
        for (size_t i = 0; i < edges.size(); ++i) {
            const auto& e = edges[i];
            if (e.IsReversed) {
                continue;
            }
            for (TSetBitsIt<TNodeSet> bits(e.Left | e.Right); bits.HasNext();) {
                TNodeSet leaf;
                leaf.set(bits.Next());
                Memo_.at(leaf).Incident.Set(i);
            }
        }

        TDPHypEnumerator(Graph_, *this).Enumerate();
        Y_ENSURE(Contains(Root_), "No complete join plan");
        return std::static_pointer_cast<TJoinOptimizerNodeInternal>(Memo_.at(Root_).Plans.OnlyPlan());
    }

private:
    friend class TDPHypEnumerator<TNodeSet, TPropertyJoinSolver>;

    THints GetHints(const TNodeSet& set) const {
        const auto* hints = Hints_.empty() ? nullptr : Hints_.FindPtr(set);
        return hints ? *hints : THints{};
    }

    // A group can exist with no plans if every implementation was rejected.
    bool Contains(const TNodeSet& set) const {
        const auto* group = Memo_.FindPtr(set);
        return group && !group->Plans.Empty();
    }

    void CheckTimeout() {
        if (++Steps_ % 128 == 0 && TClock::now() >= Deadline_) {
            ythrow yexception() << "CBO timed out";
        }
    }

    void Join(const TNodeSet& a, const TNodeSet& b) {
        CheckTimeout();
        const auto& first = Memo_.at(a);
        const auto& second = Memo_.at(b);
        const TJoinCut inputs(Graph_, a, b, first.Incident, second.Incident);
        if (!inputs.Forward && !inputs.Reverse) {
            return;
        }
        const auto set = a | b;
        auto& output = Memo_[set];
        if (output.Plans.Empty()) {
            output.Incident = first.Incident | second.Incident;
        }
        TJoinContext cut{output.Plans, GetHints(set), set == Root_, TJoinKeys(inputs), inputs.FilterSelectivity()};
        // DPHyp orders the pair by vertex ID. Prefer the original edge
        // direction when both orders are legal so cost ties stay stable.
        const bool flip = !inputs.Forward || (inputs.Reverse && inputs.Edges.front()->IsReversed);
        const auto forward = inputs.Orient(flip);
        const auto reverse = inputs.Orient(!flip);
        const auto& left = flip ? second.Plans : first.Plans;
        const auto& right = flip ? first.Plans : second.Plans;

        // A hint can override the provider's cost thresholds, but a lookup
        // still needs a key. Only an inner residual can run after the lookup.
        const auto& op = forward.Edge();
        auto supports = [&](EJoinAlgoType algo) {
            if (algo == EJoinAlgoType::LookupJoin || algo == EJoinAlgoType::LookupJoinReverse) {
                return !cut.Keys.Left.empty() && (op.JoinKind == InnerJoin || op.JoinFilters.empty());
            }
            return true;
        };
        auto consider = [&](auto choice) {
            TryImplementation(cut, left, right, forward, choice);
            if (inputs.Forward && inputs.Reverse) {
                TryImplementation(cut, right, left, reverse, choice);
            }
        };
        if (auto* hint = cut.Hints.Algorithm; hint && supports(hint->Algo)) {
            hint->Applied = true;
            consider(hint->Algo);
            return;
        }
        cut.Hints.Algorithm = nullptr;
        for (auto algo : AllJoinAlgos) {
            if (supports(algo)) {
                consider(algo);
            }
        }
        for (auto implementation : Provider_.AdditionalJoinImplementations(op.JoinKind)) {
            // Equal keys can have different payloads and hence different
            // matches. Grouping by key would discard that distinction.
            if (implementation.Preparation == EJoinPreparation::DistinctRightKeys && !op.JoinFilters.empty()) {
                continue;
            }
            consider(implementation);
        }
    }

    // Bind one rule per property before projecting either frontier. If two
    // crossing edges offer partitioning on x or y, a plan worth keeping
    // for x may be redundant for y. If Bind supplies no rule, this branch
    // stops before we form any pairs.
    template <class TChoice, class... TRules>
    Y_FORCE_INLINE void TryImplementation(const TJoinContext& cut, const TFrontier& left, const TFrontier& right,
                                          const TOrientation& inputs, TChoice choice, const TRules&... rules) {
        const TJoinImplementation impl{choice};
        if constexpr (sizeof...(rules) < sizeof...(TProperties)) {
            std::get<sizeof...(rules)>(Properties_).Bind(inputs, impl, [&](const auto& rule) {
                TryImplementation(cut, left, right, inputs, choice, rules..., rule);
            });
        } else {
            const auto& edge = inputs.Edge();
            const auto& lhsKeys = inputs.Flipped ? cut.Keys.Right : cut.Keys.Left;
            const auto& rhsKeys = inputs.Flipped ? cut.Keys.Left : cut.Keys.Right;
            auto visit = [&](const TEntry& lhs, const TEntry& rhs) {
                auto combine = [&](const TOptimizerStatistics& l, const TOptimizerStatistics& r) {
                    auto cost = [&](const TJoinActions& actions) {
                        Cost(cut, lhs, rhs, edge, impl, {l, lhsKeys}, {r, rhsKeys}, actions, rules...);
                    };
                    const TJoinActions actions{.Alternative = lhs.Alternative || rhs.Alternative};
                    TStates::ForEachChoice(lhs.States, rhs.States, actions, cost, rules...);
                };
                // Keep the provider callback out of the direct algorithm loop.
                if constexpr (std::same_as<TChoice, EJoinAlgoType>) {
                    if (cut.Hints.Algorithm ||
                        Provider_.IsJoinApplicable(lhs.Plan, rhs.Plan, lhsKeys, rhsKeys, impl.Algo, edge.ExecutionKind())) {
                        combine(lhs.Plan->Stats, rhs.Plan->Stats);
                    }
                } else {
                    Provider_.WithPreparedInputs(impl, edge.JoinKind, {*lhs.Plan, lhsKeys}, {*rhs.Plan, rhsKeys}, combine);
                }
            };
            TFrontier::ForEachPair(left, right, visit, rules...);
        }
    }

    struct TCostInput {
        const TOptimizerStatistics& Stats;
        const TJoinKeyList& Keys;
    };

    // Both paths price the same join, hints and actions. Preparation changes
    // only the input estimates. Bind sees the implementation so each property
    // can account for any layout the preparation destroys or supplies.
    template <class... TRules>
    Y_FORCE_INLINE void Cost(const TJoinContext& cut, const TEntry& lhs, const TEntry& rhs, const TEdge& edge,
                             TJoinImplementation impl, TCostInput left, TCostInput right, const TJoinActions& actions,
                             const TRules&... rules) {
        if constexpr (sizeof...(rules) != 0) {
            CheckTimeout();
        }
        const auto filter = cut.FilterSelectivity;
        auto stats = Provider_.ComputeJoinStatsV2(left.Stats, right.Stats, left.Keys, right.Keys, impl.Algo,
            edge.ExecutionKind(), filter ? nullptr : cut.Hints.Rows, actions.ShuffleLeft.has_value(),
            actions.ShuffleRight.has_value(), filter ? nullptr : cut.Hints.Bytes);

        // If a join produces 40 rows and a residual filter passes 10%, charge
        // the join for 40 rows and let its parent see 4. Apply hints to the
        // filtered result. StatsBeforeFilter belongs to the join itself.
        const auto rows = stats.Nrows;
        const auto bytes = stats.ByteSize;
        const auto selectivity = stats.Selectivity;
        if (filter) {
            stats.Nrows *= *filter;
            stats.ByteSize *= *filter;
            stats.Selectivity *= *filter;
            cut.Hints.Apply(stats);
        }
        // Each property sees all actions, including work requested by other
        // properties that may affect what this join preserves.
        TStates states{rules.Deliver(stats, lhs.States.template Get<TProperties>(),
                                     rhs.States.template Get<TProperties>(), actions)...};
        auto make = [&] {
            // Allocate a node only when the plan enters the frontier.
            // AddMissingConditions fills in the other predicates on the winner.
            auto node = std::make_shared<TJoinOptimizerNodeInternal>(std::move(stats), lhs.Plan, rhs.Plan,
                edge.LeftJoinKeys, edge.RightJoinKeys, edge.JoinKind, impl, edge.LeftAny, edge.RightAny);
            if (filter) {
                node->StatsBeforeFilter = std::make_shared<TOptimizerStatistics>(node->Stats);
                node->StatsBeforeFilter->Nrows = rows;
                node->StatsBeforeFilter->ByteSize = bytes;
                node->StatsBeforeFilter->Selectivity = selectivity;
            }
            actions.Apply(*node);
            return node;
        };
        cut.Output.Insert(stats.Cost, actions.Alternative, std::move(states), cut.Root, make,
            std::get<TProperties>(Properties_)...);
    }

    TGraph& Graph_;
    IProviderContext& Provider_;
    std::chrono::milliseconds Timeout_;
    std::tuple<TProperties...> Properties_;
    THashMap<TNodeSet, TGroup, std::hash<TNodeSet>> Memo_;
    THashMap<TNodeSet, THints, std::hash<TNodeSet>> Hints_;
    TNodeSet Root_;
    TClock::time_point Deadline_;
    ui32 Steps_ = 0;
};

} // namespace NKikimr::NKqp
