#pragma once

#include "kqp_opt_dphyp_solver.h"
#include "kqp_opt_join_cut.h"
#include "kqp_opt_join_properties.h"

#include <chrono>
#include <tuple>

namespace NKikimr::NKqp {

// Plan selection in DPHyp (EmitCsgCmp in "Dynamic Programming Strikes Back", Section 3.5).
// Memo_[S] holds the alternatives for one relation set S. For each cut of S,
// Join tries the legal orientations and algorithms against the two child groups.
// With no properties the same search keeps just the cheapest plan for S.
// See properties/contract.h for the interfaces and TDistributionProperty
// for a property that can offer several physical choices.
template <class TNodeSet, CJoinProperty<typename TJoinCut<TNodeSet>::TOrientation>... TProperties>
class TPropertyJoinSolver {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;
    using TOrientation = typename TJoinCut<TNodeSet>::TOrientation;
    using TIndex = typename TJoinCut<TNodeSet>::TIndex;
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
        TIndex Index;
    };

    struct TJoinContext {
        TFrontier& Output;
        const TJoinKeys& Keys;
        THints Hints;
        bool Root;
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
                Memo_.at(leaf).Index.Incident.Set(i);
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

    // A group can exist with no plans if every algorithm was rejected.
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
        const TJoinCut cut(Graph_, a, b, first.Index, second.Index);
        if (!cut.IsValid()) {
            return;
        }
        const auto set = a | b;
        auto& output = Memo_[set];
        const auto keys = cut.SearchKeys(first.Index, second.Index);
        if (output.Plans.Empty()) {
            output.Index = TIndex::Combine(first.Index, second.Index, keys);
        }
        const TJoinContext context{output.Plans, keys, GetHints(set), set == Root_, cut.FilterSelectivity()};
        const auto inputs = cut.Preferred();
        const auto& left = inputs.Flipped ? second.Plans : first.Plans;
        const auto& right = inputs.Flipped ? first.Plans : second.Plans;

        // JoinType forces an algorithm, bypassing applicability checks.
        // The cut, including JoinOrder, determines the legal orientations.
        auto consider = [&](EJoinAlgoType algo) {
            TryAlgorithm(context, left, right, inputs, algo);
            if (cut.CanSwap()) {
                TryAlgorithm(context, right, left, inputs.Swapped(), algo);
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
    }

    // Bind one rule per property before projecting either frontier. If two
    // crossing edges offer partitioning on x or y, a plan worth keeping
    // for x may be redundant for y. If Bind supplies no rule, this branch
    // stops before we form any pairs.
    template <class... TRules>
    Y_FORCE_INLINE void TryAlgorithm(const TJoinContext& context, const TFrontier& left, const TFrontier& right,
                                     const TOrientation& inputs, EJoinAlgoType algo, const TRules&... rules) {
        if constexpr (sizeof...(rules) < sizeof...(TProperties)) {
            using TProperty = std::tuple_element_t<sizeof...(rules), decltype(Properties_)>;
            const auto& property = std::get<TProperty>(Properties_);
            property.Bind(inputs, algo, [&](const CJoinRule<typename TProperty::TState> auto& rule) {
                TryAlgorithm(context, left, right, inputs, algo, rules..., rule);
            });
        } else {
            const auto& edge = inputs.PrimaryEdge();
            const auto& lhsKeys = inputs.Flipped ? context.Keys.Right : context.Keys.Left;
            const auto& rhsKeys = inputs.Flipped ? context.Keys.Left : context.Keys.Right;
            auto visit = [&](const TEntry& lhs, const TEntry& rhs) {
                if (!context.Hints.Algorithm && !Provider_.IsJoinApplicable(lhs.Plan, rhs.Plan, lhsKeys, rhsKeys, algo, edge.JoinKind)) {
                    return;
                }
                auto cost = [&](const TJoinActions& actions) {
                    Cost(context, lhs, rhs, edge, lhsKeys, rhsKeys, algo, actions, rules...);
                };
                const TJoinActions actions{.Alternative = lhs.Alternative || rhs.Alternative};
                TStates::ForEachChoice(lhs.States, rhs.States, actions, cost, rules...);
            };
            TFrontier::ForEachPair(left, right, visit, rules...);
        }
    }

    template <class... TRules>
    Y_FORCE_INLINE void Cost(const TJoinContext& context, const TEntry& lhs, const TEntry& rhs, const TEdge& edge,
                             const TJoinKeyList& leftKeys, const TJoinKeyList& rightKeys, EJoinAlgoType algo,
                             const TJoinActions& actions, const TRules&... rules) {
        if constexpr (sizeof...(rules) != 0) {
            CheckTimeout();
        }
        const auto filter = context.FilterSelectivity;
        auto stats = Provider_.ComputeJoinStatsV2(lhs.Plan->Stats, rhs.Plan->Stats, leftKeys, rightKeys,
            algo, edge.JoinKind, filter ? nullptr : context.Hints.Rows, actions.ShuffleLeft(),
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
                edge.JoinKind, algo, edge.LeftAny, edge.RightAny);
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
