#pragma once

#include "kqp_opt_dphyp_solver.h"
#include "kqp_opt_join_cut.h"
#include "kqp_opt_join_properties.h"

#include <chrono>
#include <tuple>

namespace NKikimr::NKqp {

class TDistributionProperty;

// DPHyp decides which sets can join. Each enabled property defines dominance
// (Covers) and binds a rule to each oriented algorithm. The rule describes
// the relevant inputs, requests physical work and derives the output state.
template <class TNodeSet, class... TProperties>
class TPropertyJoinSolver {
    using TGraph = TJoinHypergraph<TNodeSet>;
    using TEdge = typename TGraph::TEdge;
    using TOrientation = typename TJoinCut<TNodeSet>::TOrientation;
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
        TJoinFrontier Plans;
        TDynBitMap Incident;
    };

    struct TCut {
        TJoinFrontier& Output;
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
            Memo_[set].Plans.Seed(leaf);
        }
        // One bit per predicate. A cut only needs edges touching both
        // inputs. The full eligibility check still belongs to TJoinCut.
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
        const TCut cut{output.Plans, GetHints(set), set == Root_, TJoinKeys(inputs), inputs.FilterSelectivity(Graph_)};
        const bool flip = !inputs.Forward || (inputs.Reverse && inputs.Edges.front()->IsReversed);
        const auto forward = inputs.Orient(flip);
        const auto reverse = inputs.Orient(!flip);
        const auto& left = flip ? second.Plans : first.Plans;
        const auto& right = flip ? first.Plans : second.Plans;

        auto consider = [&](EJoinAlgoType algo, bool forced = false, bool commute = true) {
            TryAlgorithm(cut, left, right, forward, algo, forced);
            if (commute && inputs.Forward && inputs.Reverse) {
                TryAlgorithm(cut, right, left, reverse, algo, forced);
            }
        };
        ForEachAlgorithm(forward.Edge().JoinKind, cut.Hints.Algorithm, consider);
    }

    // Preserve the existing algorithm sets, hint orientation and cross-join convention.
    template <class F>
    static void ForEachAlgorithm(EJoinKind kind, TJoinAlgoHints::TJoinAlgoHint* hint, F visit) {
        constexpr bool distribution = (std::is_same_v<TProperties, TDistributionProperty> || ...);
        if (distribution && kind == Cross) {
            visit(EJoinAlgoType::Undefined, true);
        } else if (hint) {
            if (!distribution) {
                hint->Applied = true;
            }
            visit(hint->Algo, true, distribution);
        } else if constexpr (distribution) {
            for (auto algo : {EJoinAlgoType::MapJoin, EJoinAlgoType::GraceJoin, EJoinAlgoType::ReverseBlockJoin}) {
                visit(algo);
            }
        } else {
            for (auto algo : AllJoinAlgos) {
                visit(algo);
            }
        }
    }

    // A property can bind several rules, each with its own view of which
    // inputs are useful. Project the frontiers only after all rules are bound.
    template <class... TRules>
    Y_FORCE_INLINE void TryAlgorithm(const TCut& cut, const TJoinFrontier& left, const TJoinFrontier& right,
                                     const TOrientation& inputs, EJoinAlgoType algo, bool forced, const TRules&... rules) {
        if constexpr (sizeof...(rules) < sizeof...(TProperties)) {
            std::get<sizeof...(rules)>(Properties_).Bind(inputs, algo, [&](const auto& rule) {
                TryAlgorithm(cut, left, right, inputs, algo, forced, rules..., rule);
            });
        } else {
            const auto& edge = inputs.Edge();
            const auto& keys = cut.Keys;
            const auto& lhsKeys = inputs.Flipped ? keys.Right : keys.Left;
            const auto& rhsKeys = inputs.Flipped ? keys.Left : keys.Right;
            auto visit = [&](const TJoinPlan& lhs, const TJoinPlan& rhs, bool alternative) {
                if (!forced && !Provider_.IsJoinApplicable(lhs, rhs, lhsKeys, rhsKeys, algo, edge.JoinKind)) {
                    return;
                }
                auto cost = [&](const TJoinActions& actions) {
                    Cost(cut, lhs, rhs, edge, lhsKeys, rhsKeys, algo, actions, rules...);
                };
                TJoinActions{.Alternative = alternative}.ForEach(lhs->Stats, rhs->Stats, cost, rules...);
            };
            TJoinFrontier::ForEachPair(left, right, visit, rules...);
        }
    }

    template <class... TRules>
    Y_FORCE_INLINE void Cost(const TCut& cut, const TJoinPlan& lhs, const TJoinPlan& rhs, const TEdge& edge,
              const TJoinKeyList& leftKeys, const TJoinKeyList& rightKeys, EJoinAlgoType algo,
              const TJoinActions& actions, const TRules&... rules) {
        if constexpr (sizeof...(rules) != 0) {
            CheckTimeout();
        }
        const auto filter = cut.FilterSelectivity;
        auto stats = Provider_.ComputeJoinStatsV2(lhs->Stats, rhs->Stats, leftKeys, rightKeys,
            algo, edge.JoinKind, filter ? nullptr : cut.Hints.Rows, actions.ShuffleLeft.has_value(),
            actions.ShuffleRight.has_value(), filter ? nullptr : cut.Hints.Bytes);
        (rules.Deliver(stats, lhs->Stats, rhs->Stats, actions), ...);

        if (filter) {
            // The join pays for its full output. Only its parent sees the
            // filtered cardinality, with hints applied to the group result.
            auto output = stats;
            output.Nrows *= *filter;
            output.ByteSize *= *filter;
            output.Selectivity *= *filter;
            cut.Hints.Apply(output);
            Retain(cut, lhs, rhs, edge, algo, actions, output, &stats);
        } else {
            Retain(cut, lhs, rhs, edge, algo, actions, stats, nullptr);
        }
    }

    void Retain(const TCut& cut, const TJoinPlan& lhs, const TJoinPlan& rhs, const TEdge& edge,
                EJoinAlgoType algo, const TJoinActions& actions, TOptimizerStatistics& stats, TOptimizerStatistics* beforeFilter) {
        auto make = [&] {
            // Internal nodes borrow graph-owned keys. Completion restores
            // the remaining predicates on the selected tree.
            auto node = MakeJoinInternal(std::move(stats), lhs, rhs, edge.LeftJoinKeys, edge.RightJoinKeys,
                edge.JoinKind, algo, edge.LeftAny, edge.RightAny, std::nullopt);
            if (beforeFilter) {
                node->StatsBeforeFilter = std::make_shared<TOptimizerStatistics>(std::move(*beforeFilter));
            }
            actions.Apply(*node);
            return node;
        };
        // No parent can use a different property at the root.
        if (cut.Root || sizeof...(TProperties) == 0) {
            cut.Output.KeepCheapest(stats.Cost, actions.Alternative, make);
        } else {
            cut.Output.Insert(stats, actions.Alternative, [&](const auto& a, const auto& b) {
                return (std::get<TProperties>(Properties_).Covers(a, b) && ...);
            }, make);
        }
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
