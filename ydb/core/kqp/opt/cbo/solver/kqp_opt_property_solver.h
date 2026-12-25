#pragma once

#include "kqp_opt_dphyp_solver.h"
#include "kqp_opt_join_cut.h"
#include "kqp_opt_join_keys.h"
#include "kqp_opt_join_properties.h"
#include "kqp_opt_predicate_selectivity.h"

#include <chrono>
#include <concepts>
#include <tuple>

namespace NKikimr::NKqp {

// Plan selection in DPHyp (EmitCsgCmp in "Dynamic Programming Strikes Back", Section 3.5).
// Memo_[S] holds the alternatives for one relation set S. For each cut of S,
// Join tries the legal orientations and implementations against the two child groups.
// With no properties the same search keeps just the cheapest plan for S.
// See properties/contract.h for the interfaces and TDistributionProperty
// for a property that can offer several physical choices.
template <class TNodeSet, CJoinProperty<typename TJoinCut<TNodeSet>::TOrientation>... TProperties>
class TPropertyJoinSolver {
    using TGraph = TJoinHypergraph<TNodeSet>;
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

    // Every legal plan for a relation set has enforced all predicates whose
    // eligibility sets it contains. Cache those facts once per group.
    struct TGroup {
        TFrontier Plans;
        TDynBitMap Incident;
        TJoinKeys::TEqualities Equalities;
    };

    struct TJoinContext {
        TFrontier& Output;
        THints Hints;
        bool Root;
        std::optional<double> FilterSelectivity;
    };

    // A frontier and its keys always change sides together.
    struct TSide {
        const TFrontier& Plans;
        const TJoinKeyList& Keys;
    };

    // Shared by all pairs surviving this implementation's input rules.
    struct TBoundJoin {
        const TJoinContext& Context;
        const typename TGraph::TEdge& Edge;
        const TJoinKeyList& LeftKeys;
        const TJoinKeyList& RightKeys;
        TJoinImplementation Implementation;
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

    // TJoinKeys already removed implied comparisons. Assume independence
    // only among the remaining filters and price them once per cut.
    std::optional<double> EstimateFilters(const TJoinKeys& keys) const {
        if (keys.Filters.empty()) {
            return std::nullopt;
        }
        auto stats = [&](const TJoinColumn& key) -> const TOptimizerStatistics& {
            return Graph_.GetNodes()[Graph_.GetNodeId(key.RelName)].RelationOptimizerNode->Stats;
        };
        double selectivity = 1.;
        for (const auto& [left, right] : keys.Filters) {
            selectivity *= EstimateColumnEquality(stats(left), left.AttributeName, stats(right), right.AttributeName);
        }
        return selectivity;
    }

    void Join(const TNodeSet& a, const TNodeSet& b) {
        CheckTimeout();
        const auto& first = Memo_.at(a);
        const auto& second = Memo_.at(b);
        const TJoinCut cut(Graph_, a, b, first.Incident, second.Incident);
        if (!cut.IsValid()) {
            return;
        }
        const auto inputs = cut.Preferred();
        const auto& lhs = inputs.Flipped ? second : first;
        const auto& rhs = inputs.Flipped ? first : second;
        const TJoinKeys keys(inputs, lhs.Equalities, rhs.Equalities);
        const auto set = a | b;
        const auto [it, inserted] = Memo_.try_emplace(set);
        if (inserted) {
            it->second.Incident = first.Incident | second.Incident;
            it->second.Equalities = keys.SaveEqualities();
        }
        const TJoinContext context{it->second.Plans, GetHints(set), set == Root_, EstimateFilters(keys)};
        const TSide left{lhs.Plans, keys.Left};
        const TSide right{rhs.Plans, keys.Right};

        // JoinType forces a direct algorithm, bypassing applicability checks.
        // The cut, including JoinOrder, determines the legal orientations.
        auto consider = [&](auto choice) {
            TryImplementation(context, inputs, left, right, choice);
            if (cut.CanSwap()) {
                TryImplementation(context, inputs.Swapped(), right, left, choice);
            }
        };
        if (auto* hint = context.Hints.Algorithm) {
            hint->Applied = true;
            consider(hint->Algo);
            return;
        }
        for (auto algo : AllJoinAlgos) {
            consider(algo);
        }
        for (auto implementation : Provider_.AdditionalJoinImplementations(inputs.PrimaryEdge().JoinKind)) {
            consider(implementation);
        }
    }

    // Bind one rule per property before projecting either frontier. If two
    // crossing edges offer partitioning on x or y, a plan worth keeping
    // for x may be redundant for y. If Bind supplies no rule, this branch
    // stops before we form any pairs.
    template <class TChoice, class... TRules>
    Y_FORCE_INLINE void TryImplementation(const TJoinContext& context, const TOrientation& inputs,
                                          TSide left, TSide right, TChoice choice, const TRules&... rules) {
        const TJoinImplementation impl{choice};
        if constexpr (sizeof...(rules) < sizeof...(TProperties)) {
            using TProperty = std::tuple_element_t<sizeof...(rules), decltype(Properties_)>;
            const auto& property = std::get<TProperty>(Properties_);
            property.Bind(inputs, impl, [&](const CJoinRule<typename TProperty::TState> auto& rule) {
                TryImplementation(context, inputs, left, right, choice, rules..., rule);
            });
        } else {
            const TBoundJoin join{context, inputs.PrimaryEdge(), left.Keys, right.Keys, impl};
            auto visit = [&](const TEntry& lhs, const TEntry& rhs) {
                TryPair<TChoice>(join, lhs, rhs, rules...);
            };
            TFrontier::ForEachPair(left.Plans, right.Plans, visit, rules...);
        }
    }

    template <class TChoice, class... TRules>
    Y_FORCE_INLINE void TryPair(const TBoundJoin& join, const TEntry& lhs, const TEntry& rhs, const TRules&... rules) {
        const auto& [context, edge, lhsKeys, rhsKeys, impl] = join;
        auto combine = [&](const TOptimizerStatistics& left, const TOptimizerStatistics& right) {
            auto cost = [&](const TJoinActions& actions) {
                Cost(join, lhs, rhs, left, right, actions, rules...);
            };
            const TJoinActions actions{.Alternative = lhs.Alternative || rhs.Alternative};
            TStates::ForEachChoice(lhs.States, rhs.States, actions, cost, rules...);
        };

        // A prepared implementation decides applicability on its own inputs.
        // Keep the provider callback out of the direct algorithm loop.
        if constexpr (std::same_as<TChoice, EJoinAlgoType>) {
            if (context.Hints.Algorithm ||
                Provider_.IsJoinApplicable(lhs.Plan, rhs.Plan, lhsKeys, rhsKeys, impl.Algo, edge.JoinKind)) {
                combine(lhs.Plan->Stats, rhs.Plan->Stats);
            }
        } else {
            Provider_.WithPreparedInputs(impl, edge.JoinKind, {*lhs.Plan, lhsKeys}, {*rhs.Plan, rhsKeys}, combine);
        }
    }

    // Both paths price the same join, hints and actions. Preparation changes
    // only the input estimates. Bind sees the implementation so each property
    // can account for any layout the preparation destroys or supplies.
    template <class... TRules>
    Y_FORCE_INLINE void Cost(const TBoundJoin& join, const TEntry& lhs, const TEntry& rhs,
                             const TOptimizerStatistics& left, const TOptimizerStatistics& right,
                             const TJoinActions& actions, const TRules&... rules) {
        if constexpr (sizeof...(rules) != 0) {
            CheckTimeout();
        }
        const auto& [context, edge, lhsKeys, rhsKeys, impl] = join;
        const auto filter = context.FilterSelectivity;
        auto stats = Provider_.ComputeJoinStatsV2(left, right, lhsKeys, rhsKeys, impl.Algo,
            edge.JoinKind, filter ? nullptr : context.Hints.Rows, actions.ShuffleLeft(),
            actions.ShuffleRight(), filter ? nullptr : context.Hints.Bytes);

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
            context.Hints.Apply(stats);
        }
        // Each property sees all actions, including work requested by other
        // properties that may affect what this join preserves.
        TStates states{rules.Deliver(stats, lhs.States.template Get<TProperties>(),
                                     rhs.States.template Get<TProperties>(), actions)...};
        auto make = [&] {
            // Allocate only on admission. The winner reconstructs its cut
            // after search, so candidates need no key vectors.
            auto node = std::make_shared<TJoinOptimizerNodeInternal>(std::move(stats), lhs.Plan, rhs.Plan,
                edge.JoinKind, impl, edge.LeftAny, edge.RightAny);
            if (filter) {
                node->StatsBeforeFilter = std::make_shared<TOptimizerStatistics>(node->Stats);
                node->StatsBeforeFilter->Nrows = rows;
                node->StatsBeforeFilter->ByteSize = bytes;
                node->StatsBeforeFilter->Selectivity = selectivity;
            }
            actions.Apply(*node);
            return node;
        };
        context.Output.Insert(stats.Cost, actions.Alternative, std::move(states), context.Root, make,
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
