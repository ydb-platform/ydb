#pragma once

#include "kqp_opt_dphyp_solver.h"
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
    using TClock = std::chrono::steady_clock;

    struct THints {
        TCardinalityHints::TCardinalityHint* Rows = nullptr;
        TCardinalityHints::TCardinalityHint* Bytes = nullptr;
        TJoinAlgoHints::TJoinAlgoHint* Algorithm = nullptr;
    };

    struct TCut {
        TJoinFrontier& Output;
        THints Hints;
        bool Root;
        std::tuple<TProperties...> Properties;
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
            const auto hint = GetHints(set);
            if (hint.Rows) {
                leaf->Stats.Nrows = hint.Rows->ApplyHint(leaf->Stats.Nrows);
            }
            if (hint.Bytes) {
                leaf->Stats.ByteSize = hint.Bytes->ApplyHint(leaf->Stats.ByteSize);
            }
            Memo_[set].Seed(leaf);
        }

        TDPHypEnumerator(Graph_, *this).Enumerate();
        Y_ENSURE(Contains(Root_), "No complete join plan");
        return std::static_pointer_cast<TJoinOptimizerNodeInternal>(Memo_.at(Root_).OnlyPlan());
    }

private:
    friend class TDPHypEnumerator<TNodeSet, TPropertyJoinSolver>;

    THints GetHints(const TNodeSet& set) const {
        const auto* hints = Hints_.empty() ? nullptr : Hints_.FindPtr(set);
        return hints ? *hints : THints{};
    }

    bool Contains(const TNodeSet& set) const {
        const auto* plans = Memo_.FindPtr(set);
        return plans && !plans->Empty();
    }

    void CheckTimeout() {
        if (++Steps_ % 128 == 0 && TClock::now() >= Deadline_) {
            ythrow yexception() << "CBO timed out";
        }
    }

    void Join(const TNodeSet& a, const TNodeSet& b, const TEdge& witness) {
        CheckTimeout();
        const auto set = a | b;
        const TCut cut{Memo_[set], GetHints(set), set == Root_,
            {std::get<TProperties>(Properties_).ForCut(Graph_, a, b)...}};
        const auto& left = Memo_.at(witness.IsReversed ? b : a);
        const auto& right = Memo_.at(witness.IsReversed ? a : b);
        const auto& opposite = Graph_.GetEdge(witness.ReversedEdgeId);
        const auto& edge = witness.IsReversed ? opposite : witness;
        const auto& reverse = witness.IsReversed ? witness : opposite;

        auto consider = [&](EJoinAlgoType algo, bool forced = false, bool commute = true) {
            TryAlgorithm(cut, left, right, edge, algo, forced);
            if (commute && edge.IsCommutative) {
                TryAlgorithm(cut, right, left, reverse, algo, forced);
            }
        };
        ForEachAlgorithm(edge.JoinKind, cut.Hints.Algorithm, consider);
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

    Y_FORCE_INLINE void TryAlgorithm(const TCut& cut, const TJoinFrontier& left, const TJoinFrontier& right,
                                     const TEdge& edge, EJoinAlgoType algo, bool forced) {
        auto visit = [&](const TJoinPlan& lhs, const TJoinPlan& rhs, const auto&... rules) {
            if (!forced && !Provider_.IsJoinApplicable(lhs, rhs, edge.LeftJoinKeys, edge.RightJoinKeys, algo, edge.JoinKind)) {
                return;
            }
            auto cost = [&](const TJoinActions& actions) {
                Cost(cut, lhs, rhs, edge, algo, actions, rules...);
            };
            TJoinActions{}.ForEach(lhs->Stats, rhs->Stats, cost, rules...);
        };
        TJoinFrontier::ForEachPair(left, right, visit, std::get<TProperties>(cut.Properties).Bind(edge, algo)...);
    }

    template <class... TRules>
    Y_FORCE_INLINE void Cost(const TCut& cut, const TJoinPlan& lhs, const TJoinPlan& rhs, const TEdge& edge,
              EJoinAlgoType algo, const TJoinActions& actions, const TRules&... rules) {
        if constexpr (sizeof...(rules) != 0) {
            CheckTimeout();
        }
        auto stats = Provider_.ComputeJoinStatsV2(lhs->Stats, rhs->Stats, edge.LeftJoinKeys, edge.RightJoinKeys,
            algo, edge.JoinKind, cut.Hints.Rows, actions.ShuffleLeft.has_value(), actions.ShuffleRight.has_value(), cut.Hints.Bytes);
        (rules.Deliver(stats, lhs->Stats, rhs->Stats, actions), ...);

        auto make = [&] {
            auto node = MakeJoinInternal(std::move(stats), lhs, rhs, edge.LeftJoinKeys, edge.RightJoinKeys,
                edge.JoinKind, algo, edge.LeftAny, edge.RightAny, std::nullopt);
            actions.Apply(*node);
            return node;
        };
        // No parent can use a different property at the root.
        if (cut.Root || sizeof...(TProperties) == 0) {
            cut.Output.KeepCheapest(stats.Cost, make);
        } else {
            cut.Output.Insert(stats, [&](const auto& a, const auto& b) {
                return (std::get<TProperties>(Properties_).Covers(a, b) && ...);
            }, make);
        }
    }

    TGraph& Graph_;
    IProviderContext& Provider_;
    std::chrono::milliseconds Timeout_;
    std::tuple<TProperties...> Properties_;
    THashMap<TNodeSet, TJoinFrontier, std::hash<TNodeSet>> Memo_;
    THashMap<TNodeSet, THints, std::hash<TNodeSet>> Hints_;
    TNodeSet Root_;
    TClock::time_point Deadline_;
    ui32 Steps_ = 0;
};

} // namespace NKikimr::NKqp
