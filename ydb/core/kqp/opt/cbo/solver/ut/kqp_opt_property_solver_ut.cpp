#include "../kqp_opt_property_solver.h"
#include "../kqp_opt_join_tree_builder.h"
#include "../kqp_opt_make_join_hypergraph.h"
#include "../properties/distribution.h"

#include <ydb/core/kqp/opt/cbo/bench/kqp_join_hypergraph_generator.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>
#include <set>
#include <unordered_set>

namespace NKikimr::NKqp {
namespace {

using TSet = std::bitset<64>;
using TGraph = TJoinHypergraph<TSet>;
constexpr auto Timeout = std::chrono::seconds(30);

TString Order(const TJoinPlan& plan) {
    if (plan->Kind == RelNodeType) {
        return plan->Labels().front();
    }
    const auto join = std::static_pointer_cast<TJoinOptimizerNodeInternal>(plan);
    return "(" + Order(join->LeftArg) + "," + Order(join->RightArg) + ")";
}

struct TProvider : TBaseProviderContext {
    double MapSurcharge = 0.;
    double ComputeJoinCost(const TOptimizerStatistics& left, const TOptimizerStatistics& right,
                           double rows, double bytes, EJoinAlgoType algo) const override {
        return TBaseProviderContext::ComputeJoinCost(left, right, rows, bytes, algo) +
            (algo == EJoinAlgoType::MapJoin ? MapSurcharge * right.Nrows : 0.);
    }

    bool IsJoinApplicable(const TJoinPlan&, const TJoinPlan&, const TJoinKeyList&,
                          const TJoinKeyList&, EJoinAlgoType algo, EJoinKind) override {
        return algo == EJoinAlgoType::GraceJoin || algo == EJoinAlgoType::MapJoin;
    }
};

TGraph MakeGraph(const TRelationGraph& topology) {
    TGraph graph;
    for (size_t i = 0; i < topology.GetN(); ++i) {
        const double rows = 5 * (i + 1);
        graph.AddNode(std::make_shared<TRelOptimizerNode>(ToString(i), TOptimizerStatistics(BaseTable, rows, 2, 8 * rows)));
    }
    for (size_t i = 0; i < topology.GetN(); ++i) {
        for (const auto& edge : topology.GetAdjacencyList()[i]) {
            if (i < edge.Target) {
                graph.AddEdge({TSet(1ULL << i), TSet(1ULL << edge.Target), InnerJoin, false, false, true,
                    {{ToString(i), ToString(edge.ColumnLHS)}}, {{ToString(edge.Target), ToString(edge.ColumnRHS)}}});
            }
        }
    }
    return graph;
}

TOrderingsStateMachine AssignShuffleOrderings(TGraph& graph) {
    TFDStorage storage;
    for (const auto& edge : graph.GetEdges()) {
        if (edge.LeftJoinKeys.empty()) {
            continue;
        }
        storage.AddShuffling(TShuffling(edge.LeftJoinKeys));
        storage.AddEquivalence(edge.LeftJoinKeys[0], edge.RightJoinKeys[0], false);
    }
    TOrderingsStateMachine fsm(std::move(storage));
    TOrderingStatesAssigner<TSet>(graph, nullptr).Assign(fsm);
    return fsm;
}

Y_UNIT_TEST_SUITE(PropertyJoinSearch) {
    Y_UNIT_TEST(EachLegalCutOnce) {
        // The edge AB -> CD becomes eligible only after both inputs are built.
        TGraph graph;
        for (size_t i = 0; i < 5; ++i) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(ToString(i), TOptimizerStatistics{}));
        }
        for (const auto [l, r] : {std::pair{1, 2}, {4, 8}, {8, 16}, {3, 12}, {2, 16}, {1, 4}, {1, 4}}) {
            graph.AddEdge({TSet(l), TSet(r), InnerJoin, false, false, true, {}, {}});
        }
        // Widen just one of two parallel edges. The other still connects A and C.
        graph.UpdateEdgeSides(10, TSet(1), TSet(6));
        graph.UpdateEdgeSides(11, TSet(6), TSet(1));
        struct TSink {
            std::set<ui64> Sets{1, 2, 4, 8, 16};
            std::set<std::pair<ui64, ui64>> Cuts;
            size_t Remaining[32]{};
            bool Contains(TSet s) const { return Sets.contains(s.to_ullong()); }
            void CheckTimeout() {}
            void Join(TSet l, TSet r) {
                UNIT_ASSERT(Contains(l) && Contains(r));
                const ui64 a = l.to_ullong(), b = r.to_ullong();
                UNIT_ASSERT_VALUES_EQUAL(Remaining[a], 0);
                UNIT_ASSERT_VALUES_EQUAL(Remaining[b], 0);
                UNIT_ASSERT_VALUES_EQUAL(Cuts.erase(std::minmax(a, b)), 1);
                --Remaining[a | b];
                Sets.insert(a | b);
            }
        } sink;
        // Independent subset DP. Count every split before reading either
        // frontier, including splits that produce a non-cheapest alternative.
        auto connected = sink.Sets;
        for (ui64 set = 1; set < 32; ++set) {
            for (ui64 left = (set - 1) & set; left; left = (left - 1) & set) {
                const ui64 right = set ^ left;
                auto bridges = [&](const auto& edge) {
                    return (edge.Left & TSet(left)) == edge.Left && (edge.Right & TSet(right)) == edge.Right;
                };
                if (left < right && connected.contains(left) && connected.contains(right) &&
                    AnyOf(graph.GetEdges(), bridges)) {
                    sink.Cuts.emplace(left, right);
                    ++sink.Remaining[set];
                    connected.insert(set);
                }
            }
        }
        TDPHypEnumerator(graph, sink).Enumerate();
        UNIT_ASSERT(sink.Cuts.empty());
    }

    Y_UNIT_TEST(EnumerateAcrossWordBoundaries) {
        using TWideSet = std::bitset<192>;
        using TWideGraph = TJoinHypergraph<TWideSet>;
        struct TSink {
            std::unordered_set<TWideSet> Sets;
            size_t Cuts = 0;
            bool Contains(const TWideSet& set) const { return Sets.contains(set); }
            void CheckTimeout() {}
            void Join(const TWideSet& left, const TWideSet& right) {
                UNIT_ASSERT(Contains(left) && Contains(right));
                Sets.insert(left | right);
                ++Cuts;
            }
        } sink;

        TWideGraph graph;
        for (size_t i = 0; i < 192; ++i) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(ToString(i), TOptimizerStatistics{}));
            sink.Sets.insert(TWideSet{}.set(i));
        }
        // A path through six vertices. Each cut picks three of seven boundaries.
        TWideSet prev;
        for (size_t i : {0, 63, 64, 127, 128, 191}) {
            TWideSet next;
            next.set(i);
            if (prev.any()) {
                graph.AddEdge({prev, next, InnerJoin, false, false, true, {}, {}});
            }
            prev = next;
        }
        TDPHypEnumerator(graph, sink).Enumerate();
        UNIT_ASSERT_VALUES_EQUAL(sink.Cuts, 35);
    }

    Y_UNIT_TEST(ScalarPredicatesConnectAndPriceCuts) {
        // (A JOIN B ON a.x=b.x) JOIN C ON a.y=c.y AND b.z<c.z
        // B and C form a legal first join even though they have no key.
        auto leaf = [](const TString& label) {
            return std::make_shared<TRelOptimizerNode>(label, TOptimizerStatistics(BaseTable, 10, 1, 80));
        };
        auto ab = std::make_shared<TJoinOptimizerNode>(leaf("a"), leaf("b"),
            TVector<TJoinColumn>{{"a", "x"}}, TVector<TJoinColumn>{{"b", "x"}}, InnerJoin,
            EJoinAlgoType::Undefined, false, false);
        auto abc = std::make_shared<TJoinOptimizerNode>(ab, leaf("c"),
            TVector<TJoinColumn>{{"a", "y"}}, TVector<TJoinColumn>{{"c", "y"}}, InnerJoin,
            EJoinAlgoType::Undefined, false, false);
        abc->JoinFilters = {{0, {"b", "c"}, 0.125}, {1, {"a", "b", "c"}, 0.5}};
        TProvider provider;
        for (const bool distribution : {false, true}) {
            for (const bool first : {false, true}) {
                auto hints = TOptimizerHints::Parse(first ? "JoinOrder(a (c b))" : "JoinOrder((a b) c)");
                auto graph = MakeJoinHypergraph<TSet>(abc, hints, false);
                auto fsm = AssignShuffleOrderings(graph);
                auto best = distribution
                    ? TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve(hints)
                    : TPropertyJoinSolver(graph, provider, Timeout).Solve(hints);
                auto tree = MaterializeJoinTree(graph, best);
                if (first) {
                    UNIT_ASSERT_VALUES_EQUAL(Order(best), "(a,(c,b))");
                    const auto& cb = static_cast<const TJoinOptimizerNode&>(*tree->RightArg);
                    UNIT_ASSERT(cb.LeftJoinKeys.empty() && cb.ShuffleLeftSideBy.empty() && cb.ShuffleRightSideBy.empty());
                    UNIT_ASSERT_VALUES_EQUAL(cb.JoinFilters.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(cb.JoinFilters.front().Id, 0);
                    UNIT_ASSERT_VALUES_EQUAL(cb.StatsBeforeFilter->Nrows, 100.);
                    UNIT_ASSERT_VALUES_EQUAL(cb.Stats.Nrows, 12.5);
                    UNIT_ASSERT_VALUES_EQUAL(cb.Stats.ByteSize, 200.);
                    UNIT_ASSERT_VALUES_EQUAL(cb.Stats.Cost, 140.);
                    UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 2);
                    UNIT_ASSERT(tree->JoinFilters.empty());
                    UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinFilters.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinFilters.front().Id, 1);
                    UNIT_ASSERT_VALUES_EQUAL(tree->Stats.Nrows, 12.5);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(Order(best), "((a,b),c)");
                    UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(tree->JoinFilters.size(), 2);
                    UNIT_ASSERT(tree->PostJoinFilters.empty());
                    UNIT_ASSERT_VALUES_EQUAL(tree->StatsBeforeFilter->Nrows, 40.);
                    UNIT_ASSERT_VALUES_EQUAL(tree->Stats.Nrows, 2.5);
                }
            }
        }
    }

    Y_UNIT_TEST(ParallelPredicatesShareOneKeyEdge) {
        auto ab = std::make_shared<TJoinOptimizerNode>(
            std::make_shared<TRelOptimizerNode>("a", TOptimizerStatistics(BaseTable, 10)),
            std::make_shared<TRelOptimizerNode>("b", TOptimizerStatistics(BaseTable, 20)),
            TVector<TJoinColumn>{{"a", "x"}}, TVector<TJoinColumn>{{"b", "x"}}, InnerJoin,
            EJoinAlgoType::Undefined, false, false);
        ab->JoinFilters = {{0, {"a", "b"}, 0.125},
                           {1, {"a", "b"}, 0.5, TJoinPredicate::TKey{{"a", "f"}, {"b", "y"}}}};
        // Closure must find the column equality even when a scalar edge
        // connects the same pair first. Each edge has a reverse copy.
        auto graph = MakeJoinHypergraph<TSet>(ab, {}, false);
        UNIT_ASSERT_VALUES_EQUAL(graph.GetEdges().size(), 6);
        const TJoinCut cut(graph, TSet(2), TSet(1));
        UNIT_ASSERT_VALUES_EQUAL(cut.AsGiven().EdgeCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cut.AsGiven().PrimaryEdge().LeftJoinKeys.front().AttributeName, "x");
        UNIT_ASSERT_VALUES_EQUAL(cut.JoinFilters().size(), 2);
        TProvider provider;
        const auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve();
        UNIT_ASSERT(plan->StatsBeforeFilter);
        UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Nrows, plan->StatsBeforeFilter->Nrows * 0.0625);
        UNIT_ASSERT(cut.Supports(EJoinAlgoType::LookupJoin));

        // A fixed join keeps all its predicates together, including the
        // one which could otherwise supply a computed key.
        ab->IsReorderable = false;
        std::swap(ab->JoinFilters[0], ab->JoinFilters[1]);
        auto fixed = MakeJoinHypergraph<TSet>(ab, {}, false);
        const TJoinCut pinned(fixed, TSet(1), TSet(2));
        UNIT_ASSERT(pinned.IsValid() && !pinned.CanSwap() && !pinned.Preferred().Flipped);
        UNIT_ASSERT_VALUES_EQUAL(pinned.JoinFilters().size(), 2);
        const auto pinnedPlan = TPropertyJoinSolver(fixed, provider, Timeout).Solve();
        UNIT_ASSERT(pinnedPlan->StatsBeforeFilter);
        UNIT_ASSERT_VALUES_EQUAL(pinnedPlan->Stats.Nrows, pinnedPlan->StatsBeforeFilter->Nrows * 0.0625);
    }

    Y_UNIT_TEST(InferredKeyBesideScalarPredicate) {
        for (bool outer : {false, true}) {
            TGraph graph;
            for (auto name : {"a", "b", "c"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 5)));
            }
            const TSet a(1), b(2), c(4);
            graph.AddEdge({a, b, InnerJoin, false, false, true, {}, {}, {{42, {"a", "b"}, 0.5}}});
            if (outer) {
                graph.AddEdge({a, b, LeftJoin, false, false, false, {{"a", "k"}}, {{"b", "k"}}});
            }
            graph.AddEdge({a, c, InnerJoin, false, false, true, {{"a", "x"}}, {{"c", "x"}}});
            graph.AddEdge({b, c, InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
            TTransitiveClosureConstructor(graph).Construct();

            // An inner join can use the inferred key x. The LEFT JOIN
            // must keep its original key k and only the explicit filter.
            const TJoinCut cut(graph, a, b);
            const auto inputs = cut.AsGiven();
            UNIT_ASSERT_VALUES_EQUAL(inputs.EdgeCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(inputs.PrimaryEdge().LeftJoinKeys.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(inputs.PrimaryEdge().LeftJoinKeys.front().AttributeName, outer ? "k" : "x");
            UNIT_ASSERT(inputs.FilterEdges().empty());
            UNIT_ASSERT_VALUES_EQUAL(cut.JoinFilters().size(), outer ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(cut.PostJoinFilters().size(), outer ? 1 : 0);
        }
    }

    Y_UNIT_TEST(ComputedKeyOrScalarAtTheSameCut) {
        auto leaf = [](const TString& label) {
            return std::make_shared<TRelOptimizerNode>(label, TOptimizerStatistics(BaseTable, 10, 2, 160));
        };
        auto ab = std::make_shared<TJoinOptimizerNode>(leaf("a"), leaf("b"),
            TVector<TJoinColumn>{{"a", "x"}}, TVector<TJoinColumn>{{"b", "x"}}, InnerJoin,
            EJoinAlgoType::Undefined, false, false);
        auto abc = std::make_shared<TJoinOptimizerNode>(ab, leaf("c"),
            TVector<TJoinColumn>{}, TVector<TJoinColumn>{}, InnerJoin, EJoinAlgoType::Undefined, false, false);
        // A.y + B.y = C.z. The computed IU is available only on AB.
        abc->JoinFilters = {{7, {"a", "b", "c"}, 0.125, TJoinPredicate::TKey{{"a", "sum"}, {"c", "z"}}}};
        TProvider provider;
        auto solve = [&](const TString& order) {
            const auto hints = TOptimizerHints::Parse(order + " JoinType(a b c Shuffle)");
            auto graph = MakeJoinHypergraph<TSet>(abc, hints, false);
            auto fsm = AssignShuffleOrderings(graph);
            auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve(hints);
            return MaterializeJoinTree(graph, plan);
        };
        auto keyed = solve("JoinOrder(c (a b))");
        UNIT_ASSERT_VALUES_EQUAL(keyed->LeftJoinKeys.front().AttributeName, "z");
        UNIT_ASSERT_VALUES_EQUAL(keyed->RightJoinKeys.front().AttributeName, "sum");
        UNIT_ASSERT_VALUES_EQUAL(keyed->ShuffleRightSideBy.front().AttributeName, "sum");
        UNIT_ASSERT(keyed->JoinFilters.empty() && keyed->PostJoinFilters.empty());
        UNIT_ASSERT(!keyed->StatsBeforeFilter);

        abc->LeftJoinKeys.emplace_back("a", "k");
        abc->RightJoinKeys.emplace_back("c", "k");
        auto residual = solve("JoinOrder((a b) c)");
        UNIT_ASSERT_VALUES_EQUAL(residual->LeftJoinKeys.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(residual->LeftJoinKeys.front().AttributeName, "k");
        UNIT_ASSERT_VALUES_EQUAL(residual->JoinFilters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(residual->JoinFilters.front().Id, 7);
        UNIT_ASSERT_VALUES_EQUAL(residual->Stats.Nrows, residual->StatsBeforeFilter->Nrows * 0.125);

        auto split = solve("JoinOrder((a c) b)");
        UNIT_ASSERT_VALUES_EQUAL(split->PostJoinFilters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(split->PostJoinFilters.front().Id, 7);
        UNIT_ASSERT(split->PostJoinConditions.empty() && split->JoinFilters.empty());
        UNIT_ASSERT_VALUES_EQUAL(split->Stats.Nrows, split->StatsBeforeFilter->Nrows * 0.125);
    }

    Y_UNIT_TEST(ScalarPredicateAfterNullExtension) {
        TGraph graph;
        for (auto label : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(label, TOptimizerStatistics(BaseTable, 10)));
        }
        const TSet a(1), b(2), c(4);
        graph.AddEdge({a | b, c, InnerJoin, false, false, true, {}, {}, {{42, {"b", "c"}, 0.5}}});
        graph.AddEdge({a, c, InnerJoin, false, false, false, {{"a", "x"}}, {{"c", "x"}}});
        graph.AddEdge({a | c, b, LeftJoin, false, false, false, {{"a", "x"}}, {{"b", "x"}},
                       {{7, {"a", "b"}, 0.01}}});
        TProvider provider;
        auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve();
        auto tree = MaterializeJoinTree(graph, plan);
        UNIT_ASSERT_VALUES_EQUAL(tree->JoinFilters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tree->JoinFilters.front().Id, 7);
        UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinFilters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinFilters.front().Id, 42);
        UNIT_ASSERT_VALUES_EQUAL(tree->Stats.Nrows, tree->StatsBeforeFilter->Nrows * 0.5);

        // A semi join hides b, so its output cannot evaluate b.z < c.z.
        graph.GetEdge(4).JoinKind = graph.GetEdge(5).JoinKind = LeftSemi;
        const TJoinCut cut(graph, a | c, b);
        UNIT_ASSERT(!cut.IsValid());
    }

    Y_UNIT_TEST(PartitioningCanPayForItselfAtTheParent) {
        TGraph graph;
        graph.AddNode(std::make_shared<TRelOptimizerNode>("a", TOptimizerStatistics(BaseTable, 20)));
        graph.AddNode(std::make_shared<TRelOptimizerNode>("b", TOptimizerStatistics(BaseTable, 20)));
        graph.AddNode(std::make_shared<TRelOptimizerNode>("c", TOptimizerStatistics(BaseTable, 200)));
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, false, {{"a", "x"}}, {{"b", "y"}}});
        graph.AddEdge({TSet(3), TSet(4), InnerJoin, false, false, false, {{"b", "y"}}, {{"c", "z"}}});
        auto fsm = AssignShuffleOrderings(graph);
        TProvider provider;
        provider.MapSurcharge = 1.5;

        // AB costs 170 as a map join and 180 as a hash join. The latter saves
        // shuffling all 80 rows of AB when joining on the equivalent key b.y.
        auto root = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(root->LeftArg->Stats.Cost, 180);
        UNIT_ASSERT_VALUES_EQUAL(root->Stats.Cost, 4060);
        UNIT_ASSERT(root->Exchange && !root->Exchange->Left && root->Exchange->Right);
        UNIT_ASSERT(MaterializeJoinTree(graph, root)->ShuffleRightSideBy == graph.GetEdge(2).RightJoinKeys);
    }

    Y_UNIT_TEST(ShuffleChoicesRespectExecutionModeAndHashArity) {
        TRNG rng(42);
        auto graph = MakeGraph(GeneratePath(rng, 2, {.Theta = 2.0}));
        auto fsm = AssignShuffleOrderings(graph);
        const auto& edge = graph.GetEdge(0);
        auto& lhs = graph.GetNodes()[0].RelationOptimizerNode->Stats;
        auto& rhs = graph.GetNodes()[1].RelationOptimizerNode->Stats;
        lhs.LogicalOrderings = fsm.CreateState(edge.LeftJoinKeysShuffleOrderingIdx);
        rhs.LogicalOrderings = fsm.CreateState(edge.RightJoinKeysShuffleOrderingIdx);
        const auto choicesFor = [&](bool allowBothSides) {
            const TDistributionProperty distribution(fsm, allowBothSides);
            const auto rule = distribution.Bind(edge, EJoinAlgoType::GraceJoin);
            return rule.Choices(distribution.Seed(lhs), distribution.Seed(rhs), {});
        };
        auto choices = choicesFor(false);
        UNIT_ASSERT_VALUES_EQUAL(choices.size(), 3);
        UNIT_ASSERT(choices[0].ShuffleLeft() && !choices[0].ShuffleRight());
        UNIT_ASSERT(choices[1].ShuffleRight() && !choices[1].ShuffleLeft());
        UNIT_ASSERT(choices[2].ShuffleLeft() && choices[2].ShuffleRight());

        choices = choicesFor(true);
        UNIT_ASSERT_VALUES_EQUAL(choices.size(), 4);
        UNIT_ASSERT(!choices[0].ShuffleLeft() && !choices[0].ShuffleRight());

        // A two-argument hash cannot satisfy this single-key join.
        lhs.LogicalOrderings.SetShuffleHashFuncArgsCount(2);
        choices = choicesFor(true);
        UNIT_ASSERT_VALUES_EQUAL(choices.size(), 2);
        UNIT_ASSERT(choices[0].ShuffleLeft() && !choices[0].ShuffleRight());
        UNIT_ASSERT(choices[1].ShuffleLeft() && choices[1].ShuffleRight());

        rhs.LogicalOrderings.SetShuffleHashFuncArgsCount(2);
        for (bool allowBothSides : {false, true}) {
            choices = choicesFor(allowBothSides);
            UNIT_ASSERT_VALUES_EQUAL(choices.size(), 1);
            UNIT_ASSERT(choices[0].ShuffleLeft() && choices[0].ShuffleRight());
        }
    }

    Y_UNIT_TEST(OnlyPruneExchangesWhenNoOtherPropertyCanObserveThem) {
        TRNG rng(42);
        auto graph = MakeGraph(GeneratePath(rng, 2, {.Theta = 2.0}));
        auto fsm = AssignShuffleOrderings(graph);
        const auto& edge = graph.GetEdge(0);
        auto& lhs = graph.GetNodes()[0].RelationOptimizerNode->Stats;
        auto& rhs = graph.GetNodes()[1].RelationOptimizerNode->Stats;
        lhs.LogicalOrderings = fsm.CreateState(edge.LeftJoinKeysShuffleOrderingIdx);
        rhs.LogicalOrderings = fsm.CreateState(edge.RightJoinKeysShuffleOrderingIdx);
        const TDistributionProperty distribution(fsm, true);
        const auto rule = distribution.Bind(edge, EJoinAlgoType::GraceJoin);
        const auto left = distribution.Seed(lhs);
        const auto right = distribution.Seed(rhs);

        // All four placements deliver the same partition. A standalone
        // distribution rule can skip the three that require an exchange.
        size_t count = 0;
        auto visit = [&](const TJoinActions&) { ++count; };
        using TSingle = TJoinStates<TDistributionProperty>;
        TSingle::ForEachChoice(TSingle(left), TSingle(right), {}, visit, rule);
        UNIT_ASSERT_VALUES_EQUAL(count, 1);

        struct TObserver {
            using TState = bool;
            auto Choices(bool, bool, TJoinActions actions) const { return std::array{actions}; }
        };
        count = 0;
        using TMultiple = TJoinStates<TDistributionProperty, TObserver>;
        TMultiple::ForEachChoice(TMultiple(left, false), TMultiple(right, false), {}, visit, rule, TObserver{});
        UNIT_ASSERT_VALUES_EQUAL(count, 4);
    }

    Y_UNIT_TEST(ReuseOnlyRegisteredSideOfInnerJoin) {
        TGraph graph;
        for (auto name : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
        }
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, false, {{"a", "x"}}, {{"b", "y"}}});
        graph.AddEdge({TSet(3), TSet(4), InnerJoin, false, false, false, {{"b", "y"}}, {{"c", "z"}}});
        // The first join must exchange both sides, but only b.y is
        // registered. The parent can reuse it without an exchange on AB.
        TFDStorage storage;
        storage.AddShuffling(TShuffling(graph.GetEdge(2).LeftJoinKeys));
        storage.AddShuffling(TShuffling(graph.GetEdge(2).RightJoinKeys));
        TOrderingsStateMachine fsm(std::move(storage));
        TOrderingStatesAssigner<TSet>(graph, nullptr).Assign(fsm);
        UNIT_ASSERT_LT(graph.GetEdge(0).LeftJoinKeysShuffleOrderingIdx, 0);
        TProvider provider;
        provider.MapSurcharge = 50;
        auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Cost, 160);
        UNIT_ASSERT(plan->Exchange && !plan->Exchange->Left && plan->Exchange->Right);
        UNIT_ASSERT(MaterializeJoinTree(graph, plan)->ShuffleRightSideBy == graph.GetEdge(2).RightJoinKeys);
    }

    Y_UNIT_TEST(ReshufflingCompatibleInputsCanPayAtTheParent) {
        // The machine knows both layouts but lacks the equivalence a.x = b.y.
        // If only B is partitioned, reshuffle both to obtain a.x. If both are
        // partitioned, shuffle just A to obtain b.y instead of preserving A.
        // Either extra exchange costs 20 rows here and saves 80 above AB.
        for (bool both : {false, true}) {
            TGraph graph;
            graph.AddNode(std::make_shared<TRelOptimizerNode>("a", TOptimizerStatistics(BaseTable, 20)));
            graph.AddNode(std::make_shared<TRelOptimizerNode>("b", TOptimizerStatistics(BaseTable, 20)));
            graph.AddNode(std::make_shared<TRelOptimizerNode>("c", TOptimizerStatistics(BaseTable, 200)));
            graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, false, {{"a", "x"}}, {{"b", "y"}}});
            const auto key = both ? TJoinColumn("b", "y") : TJoinColumn("a", "x");
            graph.AddEdge({TSet(3), TSet(4), InnerJoin, false, false, false, {key}, {{"c", "z"}}});
            TFDStorage storage;
            for (const auto& edge : graph.GetEdges()) {
                storage.AddShuffling(TShuffling(edge.LeftJoinKeys));
            }
            TOrderingsStateMachine fsm(std::move(storage));
            TOrderingStatesAssigner<TSet>(graph, nullptr).Assign(fsm);
            const auto& edge = graph.GetEdge(0);
            const auto& nodes = graph.GetNodes();
            nodes[1].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(edge.RightJoinKeysShuffleOrderingIdx);
            if (both) {
                nodes[0].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(edge.LeftJoinKeysShuffleOrderingIdx);
            }
            TProvider provider;
            provider.MapSurcharge = 50;
            auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm, true)).Solve();
            UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Cost, (both ? 4040 : 4060));
            const auto tree = MaterializeJoinTree(graph, plan);
            const auto& child = static_cast<const TJoinOptimizerNode&>(*tree->LeftArg);
            UNIT_ASSERT(child.ShuffleLeftSideBy == edge.LeftJoinKeys);
            UNIT_ASSERT_VALUES_EQUAL(child.ShuffleRightSideBy.empty(), both);
            UNIT_ASSERT(tree->ShuffleLeftSideBy.empty());
        }
    }

    Y_UNIT_TEST(ChooseExchangeByCostWhenBothInputsMatch) {
        TGraph graph;
        graph.AddNode(std::make_shared<TRelOptimizerNode>("a", TOptimizerStatistics(BaseTable, 10, 1, 1000)));
        graph.AddNode(std::make_shared<TRelOptimizerNode>("b", TOptimizerStatistics(BaseTable, 50, 1, 100)));
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, false, {{"a", "x"}}, {{"b", "y"}}});
        auto fsm = AssignShuffleOrderings(graph);
        const auto& edge = graph.GetEdge(0);
        graph.GetNodes()[0].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(edge.LeftJoinKeysShuffleOrderingIdx);
        graph.GetNodes()[1].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(edge.RightJoinKeysShuffleOrderingIdx);

        // This provider charges by row. The wider input has fewer rows.
        TProvider provider;
        provider.MapSurcharge = 10;
        auto root = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(root->Stats.Cost, 220);
        UNIT_ASSERT(root->Exchange && root->Exchange->Left && !root->Exchange->Right);
        UNIT_ASSERT(MaterializeJoinTree(graph, root)->ShuffleLeftSideBy == edge.LeftJoinKeys);
    }

    Y_UNIT_TEST(RejectedIntermediateDoesNotBlockOtherCuts) {
        // A second rule can reject every implementation of AB. On the path
        // A-B-C this leaves only the cut A | BC, in either orientation.
        using TStats = TOptimizerStatistics;
        struct TFilter {
            struct TState {};
            struct TInput {
                bool Accepts(TState) const { return true; }
                bool Covers(TState, TState) const { return true; }
            } Left, Right;

            void Bind(const TJoinCut<TSet>::TOrientation& cut, EJoinAlgoType, std::function<void(const TFilter&)> visit) const {
                if ((cut.Left() | cut.Right()) != TSet(3)) {
                    visit(*this);
                }
            }
            TState Seed(const TStats&) const { return {}; }
            bool Covers(TState, TState) const { return true; }
            auto Choices(TState, TState, TJoinActions actions) const { return std::array{actions}; }
            TState Deliver(TStats&, TState, TState, const TJoinActions&) const { return {}; }
        };

        TRNG rng(42);
        auto graph = MakeGraph(GeneratePath(rng, 3, {.Theta = 2.0}));
        auto fsm = AssignShuffleOrderings(graph);
        TProvider provider;
        const auto best = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm), TFilter{}).Solve();
        const auto& leaf = best->LeftArg->Kind == RelNodeType ? best->LeftArg : best->RightArg;
        UNIT_ASSERT_VALUES_EQUAL(Order(leaf), "0");
    }

    Y_UNIT_TEST(SecondPropertyCanRequireAnOtherwiseDominatedChild) {
        // Exclude the complete order (((a,b),c),d). Both ways to build ABC
        // deliver the same distribution. Only the more expensive one can
        // participate in the final join with d.
        struct TExclude {
            using TState = bool;
            struct TInput {
                bool RejectMatch = false;
                bool Accepts(bool match) const { return !RejectMatch || !match; }
                bool Covers(bool a, bool b) const { return a == b; }
            } Left, Right;
            bool Match = false;

            bool Seed(const TOptimizerStatistics&) const { return false; }
            bool Covers(bool a, bool b) const { return a == b; }

            void Bind(const TJoinCut<TSet>::TOrientation& cut, EJoinAlgoType, std::function<void(const TExclude&)> visit) const {
                visit({.Left = {.RejectMatch = cut.Left() == TSet(7) && cut.Right() == TSet(8)},
                       .Match = cut.Left() == TSet(3) && cut.Right() == TSet(4)});
            }

            auto Choices(bool, bool, TJoinActions actions) const { return std::array{actions}; }
            bool Deliver(TOptimizerStatistics&, bool, bool, const TJoinActions&) const { return Match; }
        };

        TGraph graph;
        for (const auto& [name, rows] : {std::pair{"a", 5}, {"b", 10}, {"c", 100}, {"d", 20}}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, rows)));
        }
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, false, {{"a", "x"}}, {{"b", "x"}}});
        graph.AddEdge({TSet(2), TSet(4), InnerJoin, false, false, false, {{"b", "y"}}, {{"c", "y"}}});
        graph.AddEdge({TSet(7), TSet(8), InnerJoin, false, false, false, {{"c", "z"}}, {{"d", "z"}}});
        auto fsm = AssignShuffleOrderings(graph);
        TProvider provider;
        const TDistributionProperty distribution(fsm);
        const auto best = TPropertyJoinSolver(graph, provider, Timeout, distribution).Solve();
        UNIT_ASSERT_VALUES_EQUAL(Order(best), "(((a,b),c),d)");
        struct TCheckInputs : TProvider {
            bool IsJoinApplicable(const TJoinPlan& l, const TJoinPlan& r, const TJoinKeyList& left,
                                  const TJoinKeyList& right, EJoinAlgoType algo, EJoinKind kind) override {
                UNIT_ASSERT(Order(l) != "((a,b),c)");
                return TProvider::IsJoinApplicable(l, r, left, right, algo, kind);
            }
        } checked;
        for (const auto& plan : {TPropertyJoinSolver(graph, checked, Timeout, TExclude{}).Solve(),
                                 TPropertyJoinSolver(graph, checked, Timeout, distribution, TExclude{}).Solve()}) {
            UNIT_ASSERT_VALUES_EQUAL(Order(plan), "((a,(b,c)),d)");
            UNIT_ASSERT_GT(plan->Stats.Cost, best->Stats.Cost);
        }
    }

    Y_UNIT_TEST(OuterJoinDoesNotEstablishEqualityOnNullExtendedRows) {
        TGraph graph;
        graph.AddNode(std::make_shared<TRelOptimizerNode>("a", TOptimizerStatistics(BaseTable, 100)));
        graph.AddNode(std::make_shared<TRelOptimizerNode>("b", TOptimizerStatistics(BaseTable, 10)));
        graph.AddEdge({TSet(1), TSet(2), LeftJoin, false, false, false, {{"a", "x"}}, {{"b", "y"}}});
        auto fsm = AssignShuffleOrderings(graph);
        TProvider provider;
        provider.MapSurcharge = 50;
        const auto best = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT(best->Stats.LogicalOrderings.ContainsShuffle(graph.GetEdge(0).LeftJoinKeysShuffleOrderingIdx));
        UNIT_ASSERT(!best->Stats.LogicalOrderings.ContainsShuffle(graph.GetEdge(0).RightJoinKeysShuffleOrderingIdx));
    }

    Y_UNIT_TEST(DeliveredPartitionByJoinKind) {
        struct TCase {
            EJoinKind Kind;
            bool Left;
            bool Right;
        };
        // Equated keys are interchangeable only on the inner join. A cross
        // join preserves the probe input without establishing an equality.
        const TCase cases[] = {
            {InnerJoin, true, true}, {Cross, true, false},
            {LeftJoin, true, false}, {LeftSemi, true, false}, {LeftOnly, true, false},
            {RightJoin, false, true}, {RightSemi, false, true}, {RightOnly, false, true},
            {OuterJoin, false, false}, {Exclusion, false, false},
        };
        for (auto [kind, left, right] : cases) {
            TGraph graph;
            for (auto name : {"a", "b"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
            }
            TVector<TJoinColumn> x{{"a", "x"}}, y{{"b", "y"}};
            TFDStorage storage;
            const auto xId = storage.AddShuffling(TShuffling(x));
            const auto yId = storage.AddShuffling(TShuffling(y));
            storage.AddEquivalence(x.front(), y.front(), false);
            storage.AddEquivalence(y.front(), x.front(), false);
            TOrderingsStateMachine fsm(std::move(storage));
            if (kind == Cross) {
                x.clear();
                y.clear();
                graph.GetNodes()[0].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(xId);
                graph.GetNodes()[1].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(yId);
            }
            graph.AddEdge({TSet(1), TSet(2), kind, false, false, false, x, y});
            TOrderingStatesAssigner<TSet>(graph, nullptr).Assign(fsm);
            TProvider provider;
            provider.MapSurcharge = 50.;
            auto classic = TPropertyJoinSolver(graph, provider, Timeout).Solve();
            auto dist = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
            UNIT_ASSERT(classic->JoinType == kind && dist->JoinType == kind);
            UNIT_ASSERT(classic->JoinAlgo == EJoinAlgoType::GraceJoin);
            UNIT_ASSERT(dist->JoinAlgo == classic->JoinAlgo);
            if (kind == Cross) {
                UNIT_ASSERT_VALUES_EQUAL(dist->Stats.Cost, classic->Stats.Cost);
            }
            UNIT_ASSERT_VALUES_EQUAL(Order(classic), "(a,b)");
            UNIT_ASSERT_VALUES_EQUAL(Order(dist), "(a,b)");
            UNIT_ASSERT_VALUES_EQUAL(dist->Stats.LogicalOrderings.ContainsShuffle(xId), left);
            UNIT_ASSERT_VALUES_EQUAL(dist->Stats.LogicalOrderings.ContainsShuffle(yId), right);
        }
    }

    Y_UNIT_TEST(DisplacedEqualityNeedsBothOutputColumns) {
        for (auto kind : {LeftOnly, RightOnly, LeftSemi, RightSemi, InnerJoin}) {
            TGraph graph;
            for (auto name : {"a", "b"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
            }
            const TSet a(1), b(2);
            graph.AddEdge({a, b, kind, kind == InnerJoin, false, false, {{"a", "x"}}, {{"b", "x"}}});
            graph.AddEdge({a, b, InnerJoin, false, false, true, {{"a", "y"}}, {{"b", "y"}}});
            const TJoinCut cut(graph, a, b);
            if (kind == InnerJoin) {
                // ANY selects on x. The independent equality on y filters that row.
                UNIT_ASSERT(cut.IsValid() && !cut.CanSwap());
                const auto inputs = cut.Preferred();
                UNIT_ASSERT(!inputs.Flipped && inputs.PrimaryEdge().LeftAny);
                UNIT_ASSERT_VALUES_EQUAL(inputs.EdgeCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(inputs.FilterEdges().size(), 1);
            } else {
                UNIT_ASSERT(!cut.IsValid());
            }
        }
    }

    Y_UNIT_TEST(CostAllPredicatesAndReuseAnyCrossingKey) {
        struct TGraceProvider : TProvider {
            bool IsJoinApplicable(const TJoinPlan& l, const TJoinPlan& r, const TJoinKeyList& lhs,
                                  const TJoinKeyList& rhs, EJoinAlgoType algo, EJoinKind) override {
                const bool root = l->Kind == JoinNodeType || r->Kind == JoinNodeType;
                UNIT_ASSERT_VALUES_EQUAL(lhs.size(), root ? 2 : 1);
                UNIT_ASSERT_VALUES_EQUAL(rhs.size(), lhs.size());
                return algo == EJoinAlgoType::GraceJoin;
            }
        } provider;

        for (bool reverse : {false, true}) {
            TGraph graph;
            for (const auto& [name, rows] : {std::pair{"a", 5}, {"b", 5}, {"c", 5000}}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, rows, 2, rows * 8)));
            }
            graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, true, {{"a", "ab"}}, {{"b", "ba"}}});
            TGraph::TEdge ac(TSet(1), TSet(4), InnerJoin, false, false, true, {{"a", "x"}}, {{"c", "x"}});
            TGraph::TEdge bc(TSet(4), TSet(2), InnerJoin, false, false, true, {{"c", "y"}}, {{"b", "y"}});
            graph.AddEdge(reverse ? bc : ac);
            graph.AddEdge(reverse ? ac : bc);
            auto fsm = AssignShuffleOrderings(graph);
            const auto& key = graph.GetEdge(reverse ? 4 : 2);
            graph.GetNodes()[2].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(key.RightJoinKeysShuffleOrderingIdx);

            // Above the cutoff the same cut can still reuse c.x, even
            // when c.y is the primary key. Keep the classical cost.
            const TDistributionProperty distribution(fsm);
            const auto classical = TPropertyJoinSolver(graph, provider, Timeout).Solve();
            const auto cost = classical->Stats.Cost;
            auto fixed = MaterializeJoinTree(graph, classical, &distribution);
            UNIT_ASSERT_VALUES_EQUAL(fixed->Stats.Cost, cost);
            UNIT_ASSERT_VALUES_EQUAL(fixed->LeftArg->Labels().front(), "c");
            UNIT_ASSERT_VALUES_EQUAL(fixed->LeftJoinKeys.size(), 2);
            UNIT_ASSERT(fixed->ShuffleLeftSideBy.empty());
            UNIT_ASSERT_VALUES_EQUAL(fixed->ShuffleRightSideBy.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(fixed->ShuffleRightSideBy.front().AttributeName, "x");

            const auto root = TPropertyJoinSolver(graph, provider, Timeout, distribution).Solve();
            UNIT_ASSERT_VALUES_EQUAL(root->Stats.Cost, 10045);
            UNIT_ASSERT_VALUES_EQUAL(Order(root->LeftArg), "c");
            UNIT_ASSERT(root->Exchange && !root->Exchange->Left && root->Exchange->Right);
            auto tree = MaterializeJoinTree(graph, root);
            UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(tree->ShuffleRightSideBy.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tree->ShuffleRightSideBy.front().AttributeName, "x");
        }
    }

    Y_UNIT_TEST(RedundantComparisonCanStillSupplyTheShuffle) {
        TGraph graph;
        for (const auto& [name, rows] : {std::pair{"a", 5}, {"b", 5}, {"c", 5000}}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, rows, 2, rows * 8)));
        }
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, true, {{"a", "x"}}, {{"b", "x"}}});
        graph.AddEdge({TSet(1), TSet(4), InnerJoin, false, false, true,
                       {{"a", "x"}, {"a", "y"}}, {{"c", "x"}, {"c", "y"}}});
        TTransitiveClosureConstructor(graph).Construct();
        auto hints = TOptimizerHints::Parse("JoinOrder((a b) c) JoinType(a b Shuffle) JoinType(a b c Shuffle)");
        TJoinOrderHintsApplier(graph).Apply(*hints.JoinOrderHints);
        auto fsm = AssignShuffleOrderings(graph);
        const auto& cx = graph.GetEdge(4);
        UNIT_ASSERT_VALUES_EQUAL(cx.LeftJoinKeys.front().RelName, "c");
        graph.GetNodes()[2].RelationOptimizerNode->Stats.LogicalOrderings = fsm.CreateState(cx.LeftJoinKeysShuffleOrderingIdx);

        // C is partitioned on x alone. The inferred b.x=c.x edge offers
        // this partition even though a.x=c.x already tests the same value.
        const TDistributionProperty distribution(fsm);
        TProvider provider;
        for (bool deferred : {false, true}) {
            auto plan = deferred ? TPropertyJoinSolver(graph, provider, Timeout).Solve(hints)
                                 : TPropertyJoinSolver(graph, provider, Timeout, distribution).Solve(hints);
            auto tree = MaterializeJoinTree(graph, plan, deferred ? &distribution : nullptr);
            UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 2);
            UNIT_ASSERT(tree->LeftJoinKeys[0] == TJoinColumn("b", "x"));
            UNIT_ASSERT(tree->LeftJoinKeys[1] == TJoinColumn("a", "y"));
            UNIT_ASSERT(tree->ShuffleRightSideBy.empty());
            UNIT_ASSERT_VALUES_EQUAL(tree->ShuffleLeftSideBy.size(), 1);
            UNIT_ASSERT(tree->ShuffleLeftSideBy.front() == TJoinColumn("b", "x"));
        }
    }

    Y_UNIT_TEST(EquivalentJoinKeyPreservesCompositeKeyEstimate) {
        using TKey = TOptimizerStatistics::TKeyColumns;
        const auto& provider = TBaseProviderContext::Instance();
        const TOptimizerStatistics parts(BaseTable, 1000, 3, 24000, 0,
            MakeIntrusive<TKey>(TVector<TString>{"part", "supp"}));
        const TOptimizerStatistics suppliers(BaseTable, 100, 2, 1600, 0,
            MakeIntrusive<TKey>(TVector<TString>{"id"}));
        const TOptimizerStatistics lines(BaseTable, 5000, 3, 120000);
        const TVector<TJoinColumn> supp{{"ps", "supp"}}, id{{"s", "id"}};
        const TVector<TJoinColumn> lineKeys{{"l", "part"}, {"l", "supp"}};
        auto estimate = [&](const TOptimizerStatistics& input, const TVector<TJoinColumn>& keys) {
            return provider.ComputeJoinStats(lines, input, lineKeys, keys, EJoinAlgoType::GraceJoin, InnerJoin);
        };

        // Q9 can reuse the supplier partition, leaving only s.id in the
        // parent join for the supplier component of the partsupp key.
        const auto joined = provider.ComputeJoinStats(parts, suppliers, supp, id, EJoinAlgoType::GraceJoin, InnerJoin);
        const TVector<TJoinColumn> alternate{{"ps", "part"}, {"s", "id"}};
        UNIT_ASSERT_VALUES_EQUAL(estimate(joined, alternate).Nrows, lines.Nrows);
        UNIT_ASSERT_VALUES_EQUAL(estimate(joined, {{"ps", "part"}, {"ps", "supp"}}).Nrows, lines.Nrows);
        UNIT_ASSERT(estimate(joined, {{"ps", "part"}, {"other", "id"}}).Type == ManyManyJoin);
        UNIT_ASSERT(estimate(joined, {{"s", "part"}, {"s", "id"}}).Type == ManyManyJoin);
        UNIT_ASSERT(estimate(joined, {{"ps", "supp"}, {"s", "id"}}).Type == ManyManyJoin);

        // A competing plan using the same leaf must not inherit the equality.
        const auto outer = provider.ComputeJoinStats(parts, suppliers, supp, id, EJoinAlgoType::GraceJoin, LeftJoin);
        UNIT_ASSERT(estimate(outer, alternate).Type == ManyManyJoin);
        UNIT_ASSERT(estimate(parts, alternate).Type == ManyManyJoin);

        auto nullSafe = id;
        nullSafe.front().EqualNulls = true;
        const auto nullable = provider.ComputeJoinStats(parts, suppliers, supp, nullSafe, EJoinAlgoType::GraceJoin, InnerJoin);
        UNIT_ASSERT(estimate(nullable, alternate).Type == ManyManyJoin);

        const TVector<TJoinColumn> next{{"t", "id"}};
        const auto chain = provider.ComputeJoinStats(joined, suppliers, id, next, EJoinAlgoType::GraceJoin, InnerJoin);
        const TVector<TJoinColumn> transitive{{"ps", "part"}, {"t", "id"}};
        UNIT_ASSERT_VALUES_EQUAL(estimate(chain, transitive).Nrows, lines.Nrows);
        UNIT_ASSERT(estimate(joined, transitive).Type == ManyManyJoin);

        // Reverse the inputs and give S.id the same name as PS.part.
        // S.part and PS.supp still cover only one component of the key.
        const TOptimizerStatistics renamed(BaseTable, 100, 2, 1600, 0,
            MakeIntrusive<TKey>(TVector<TString>{"part"}));
        const TVector<TJoinColumn> part{{"s", "part"}};
        const auto reversed = provider.ComputeJoinStats(renamed, parts, part, supp, EJoinAlgoType::GraceJoin, InnerJoin);
        UNIT_ASSERT_VALUES_EQUAL(estimate(reversed, {{"s", "part"}, {"ps", "part"}}).Nrows, lines.Nrows);
        UNIT_ASSERT(estimate(reversed, {{"s", "part"}, {"ps", "supp"}}).Type == ManyManyJoin);
    }

    Y_UNIT_TEST(CompositeExchangeKeepsItsHashArity) {
        TGraph graph;
        for (auto name : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 5)));
        }
        const TSet a(1), b(2), c(4);
        graph.AddEdge({a, b, InnerJoin, false, false, true, {{"a", "x"}, {"a", "y"}}, {{"b", "x"}, {"b", "x"}}});
        graph.AddEdge({a, c, InnerJoin, false, false, true, {{"a", "x"}, {"a", "y"}}, {{"c", "x"}, {"c", "x"}}});
        TTransitiveClosureConstructor(graph).Construct();

        // After AB, a.x and a.y agree. Only one comparison with c.x is
        // selective, but hash(c.x, c.x) still takes two arguments.
        const TJoinKeys child(TJoinCut(graph, a, b).AsGiven(), {}, {});
        const TJoinCut root(graph, a | b, c);
        const TJoinKeys selected(root.AsGiven(), child.SaveEqualities(), {});
        UNIT_ASSERT_VALUES_EQUAL(selected.Left.size(), 1);
        auto hints = TOptimizerHints::Parse("JoinOrder((a b) c) JoinType(a b Shuffle) JoinType(a b c Shuffle)");
        TJoinOrderHintsApplier(graph).Apply(*hints.JoinOrderHints);
        TProvider provider;
        const auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve(hints);
        auto tree = MaterializeJoinTree(graph, plan);
        UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 2);
        UNIT_ASSERT(tree->LeftJoinKeys == tree->ShuffleLeftSideBy);
        UNIT_ASSERT(tree->RightJoinKeys == tree->ShuffleRightSideBy);
        UNIT_ASSERT(tree->RightJoinKeys[0] == tree->RightJoinKeys[1]);
    }

    Y_UNIT_TEST(CostTransitiveEqualitiesOnceAndKeepNullSafePredicates) {
        TGraph graph;
        for (auto name : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 5)));
        }
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, true, {{"a", "x"}}, {{"b", "x"}}});
        graph.AddEdge({TSet(2), TSet(4), InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
        TTransitiveClosureConstructor(graph).Construct();
        const TSet ab(3), c(4);
        auto keys = graph.GetEdge(2);
        keys.LeftJoinKeys.front().EqualNulls = true;
        keys.RightJoinKeys.front().EqualNulls = true;
        graph.AddEdge(keys);
        graph.AddEdge({TSet(2), c, InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "y"}}});
        const TJoinCut cut(graph, ab, c);
        UNIT_ASSERT_VALUES_EQUAL(cut.AsGiven().EdgeCount(), 4);
        const TJoinKeys child(TJoinCut(graph, TSet(1), TSet(2)).AsGiven(), {}, {});
        const TJoinKeys selected(cut.AsGiven(), child.SaveEqualities(), {});
        UNIT_ASSERT_VALUES_EQUAL(selected.Left.size(), 3);
        UNIT_ASSERT(!selected.Left[0].EqualNulls && selected.Left[1].EqualNulls);
        UNIT_ASSERT_VALUES_EQUAL(selected.Right[2].AttributeName, "y");
    }

    Y_UNIT_TEST(PostJoinEqualityCanReduceParentKeys) {
        struct TCheckKeys : TProvider {
            size_t ParentKeys;

            bool IsJoinApplicable(const TJoinPlan& left, const TJoinPlan&, const TJoinKeyList& keys,
                                  const TJoinKeyList&, EJoinAlgoType algo, EJoinKind kind) override {
                // Force (a LEFT JOIN b) JOIN c without changing edge eligibility.
                if (kind == InnerJoin && left->Kind != JoinNodeType) {
                    return false;
                }
                UNIT_ASSERT_VALUES_EQUAL(keys.size(), kind == LeftJoin ? 1 : ParentKeys);
                return algo == EJoinAlgoType::MapJoin;
            }
        } provider;

        // An unmatched a can have NULL b.x. The parent must test both
        // columns against c.x unless a post-join filter has rejected it.
        for (bool filter : {false, true}) {
            TGraph graph;
            for (auto name : {"a", "b", "c"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 5)));
            }
            const TSet a(1), b(2), c(4);
            graph.AddEdge({a, b, LeftJoin, false, false, false, {{"a", "x"}}, {{"b", "x"}}});
            if (filter) {
                graph.AddEdge({a, b, InnerJoin, false, false, true, {{"a", "x"}}, {{"b", "x"}}});
            }
            graph.AddEdge({a, c, InnerJoin, false, false, true, {{"a", "x"}}, {{"c", "x"}}});
            graph.AddEdge({b, c, InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
            TTransitiveClosureConstructor(graph).Construct();
            provider.ParentKeys = filter ? 1 : 2;
            const auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve();
            UNIT_ASSERT_VALUES_EQUAL(Order(plan), "((a,b),c)");
            const auto tree = MaterializeJoinTree(graph, plan);
            const auto& child = static_cast<const TJoinOptimizerNode&>(*tree->LeftArg);
            UNIT_ASSERT_VALUES_EQUAL(child.LeftJoinKeys.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(child.PostJoinConditions.size(), filter ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), provider.ParentKeys);
        }
    }

    Y_UNIT_TEST(MandatoryOperatorWinsOverResidualEquality) {
        TGraph graph;
        for (auto name : {"a", "b"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
        }
        graph.AddEdge({TSet(1), TSet(2), InnerJoin, false, false, true, {{"a", "x"}}, {{"b", "x"}}});
        graph.AddEdge({TSet(2), TSet(1), LeftJoin, false, false, false, {{"b", "y"}}, {{"a", "y"}}});
        TProvider provider;
        auto fsm = AssignShuffleOrderings(graph);
        auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(Order(plan), "(b,a)");
        UNIT_ASSERT(plan->JoinType == LeftJoin);
        UNIT_ASSERT_DOUBLES_EQUAL(plan->Stats.Nrows, 6., 1e-10); // 20 rows, then the default column equality.
        auto tree = MaterializeJoinTree(graph, plan);
        UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.front().AttributeName, "y");
        UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinConditions.size(), 1);
    }

    Y_UNIT_TEST(SameEqualityAsJoinKeyAndFilter) {
        for (auto kind : {InnerJoin, LeftJoin}) {
            TGraph graph;
            for (auto name : {"a", "b", "c"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
            }
            // Only A | BC is legal. The last edge has the same equality as
            // the join key, with the opposite orientation and a split endpoint.
            graph.AddEdge({TSet(2), TSet(4), InnerJoin, false, false, false, {{"b", "y"}}, {{"c", "y"}}});
            graph.AddEdge({TSet(1), TSet(6), kind, false, false, false, {{"a", "x"}}, {{"c", "x"}}});
            graph.AddEdge({TSet(4), TSet(3), InnerJoin, false, false, true, {{"c", "x"}}, {{"a", "x"}}});
            TProvider provider;
            auto fsm = AssignShuffleOrderings(graph);
            auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
            UNIT_ASSERT_VALUES_EQUAL(Order(plan), "(a,(b,c))");
            UNIT_ASSERT_DOUBLES_EQUAL(plan->Stats.Nrows, kind == InnerJoin ? 40. : 12., 1e-10);
            auto tree = MaterializeJoinTree(graph, plan);
            UNIT_ASSERT_VALUES_EQUAL(tree->PostJoinConditions.empty(), kind == InnerJoin);
        }
    }

    Y_UNIT_TEST(FilterAtFirstEligibleJoinChangesParentCost) {
        TGraph graph;
        for (auto name : {"a", "b", "c", "d"}) {
            TOptimizerStatistics stats(BaseTable, 10, 2, 80);
            stats.ColumnStatistics = MakeIntrusive<TOptimizerStatistics::TColumnStatMap>();
            stats.ColumnStatistics->Data["x"].NumUniqueVals = TStringBuf(name) == "b" ? 10 : 4;
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, stats));
        }
        // AB -> C is due at AC | B. The first actual bridge occurs later in
        // the edge list. A second copy must not reduce the estimate twice.
        graph.AddEdge({TSet(3), TSet(4), InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
        graph.AddEdge({TSet(1), TSet(4), InnerJoin, false, false, false, {{"a", "c"}}, {{"c", "a"}}});
        graph.AddEdge({TSet(5), TSet(2), LeftJoin, false, false, false, {{"a", "b"}}, {{"b", "a"}}});
        graph.AddEdge(graph.GetEdge(0));
        graph.AddEdge({TSet(7), TSet(8), InnerJoin, false, false, false, {{"c", "d"}}, {{"d", "c"}}});
        auto fsm = AssignShuffleOrderings(graph);
        TProvider provider;
        for (bool distribution : {false, true}) {
            auto solve = [&](const TOptimizerHints& hints) {
                return distribution
                    ? TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve(hints)
                    : TPropertyJoinSolver(graph, provider, Timeout).Solve(hints);
            };
            const auto plan = solve({});
            const auto& child = plan->LeftArg->Stats;
            UNIT_ASSERT_VALUES_EQUAL(Order(plan), "(((a,c),b),d)");
            UNIT_ASSERT_VALUES_EQUAL(child.Cost, 130); // Join produces 40 rows before the filter.
            UNIT_ASSERT_VALUES_EQUAL(child.Nrows, 4);
            UNIT_ASSERT_VALUES_EQUAL(child.ByteSize, 96);
            UNIT_ASSERT_DOUBLES_EQUAL(child.Selectivity, 0.1, 1e-10);
            UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Nrows, 8);
            UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Cost, 162);

            auto tree = MaterializeJoinTree(graph, plan);
            const auto& join = static_cast<const TJoinOptimizerNode&>(*tree->LeftArg);
            UNIT_ASSERT_VALUES_EQUAL(join.LeftJoinKeys.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(join.PostJoinConditions.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(join.StatsBeforeFilter->Nrows, 40);
            UNIT_ASSERT_VALUES_EQUAL(join.StatsBeforeFilter->ByteSize, 960);
            UNIT_ASSERT_VALUES_EQUAL(join.StatsBeforeFilter->Cost, join.Stats.Cost);
            UNIT_ASSERT(tree->PostJoinConditions.empty());

            TOptimizerHints hints;
            hints.CardinalityHints->PushBack({"a", "b", "c"}, TCardinalityHints::Add, 2, {});
            hints.BytesHints->PushBack({"a", "b", "c"}, TCardinalityHints::Replace, 240, {});
            const auto hinted = solve(hints);
            UNIT_ASSERT_VALUES_EQUAL(hinted->LeftArg->Stats.Nrows, 6);
            UNIT_ASSERT_VALUES_EQUAL(hinted->LeftArg->Stats.ByteSize, 240);
        }
    }

    Y_UNIT_TEST(NullExtensionCanMakeAnEqualityNecessaryAgain) {
        // The extra AB -> C edge is due at A | BC. Both columns come
        // from BC, so its earlier proof suffices unless this join can
        // replace them both with NULL.
        for (auto kind : {InnerJoin, LeftJoin, RightJoin, OuterJoin, Exclusion}) {
            TGraph graph;
            for (auto name : {"a", "b", "c"}) {
                graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
            }
            const TSet a(1), b(2), c(4);
            graph.AddEdge({b, c, InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
            graph.AddEdge({a, b | c, kind, false, false, false, {{"a", "id"}}, {{"b", "id"}}});
            graph.AddEdge({a | b, c, InnerJoin, false, false, true, {{"b", "x"}}, {{"c", "x"}}});
            TTransitiveClosureConstructor(graph).Construct();
            const TJoinKeys child(TJoinCut(graph, b, c).AsGiven(), {}, {});
            const TJoinKeys parent(TJoinCut(graph, a, b | c).AsGiven(), {}, child.SaveEqualities());
            const bool nullExtended = kind == LeftJoin || kind == OuterJoin || kind == Exclusion;
            UNIT_ASSERT_VALUES_EQUAL(parent.Filters.size(), nullExtended ? 1 : 0);
        }
    }

    Y_UNIT_TEST(EquivalentResidualsKeepParentEstimate) {
        auto leaf = [](TString name) {
            TOptimizerStatistics stats(BaseTable, 10, 2, 80);
            stats.ColumnStatistics = MakeIntrusive<TOptimizerStatistics::TColumnStatMap>();
            stats.ColumnStatistics->Data[name + "_x"].NumUniqueVals = 10;
            return std::make_shared<TRelOptimizerNode>(name, stats);
        };
        auto solve = [&](TString extra, bool distribution) {
            auto bd = std::make_shared<TJoinOptimizerNode>(leaf("b"), leaf("d"),
                TVector<TJoinColumn>{{"b", "b_x"}}, TVector<TJoinColumn>{{"d", "d_x"}},
                InnerJoin, EJoinAlgoType::Undefined, false, false);
            auto abd = std::make_shared<TJoinOptimizerNode>(leaf("a"), bd,
                TVector<TJoinColumn>{{"a", "a_id"}}, TVector<TJoinColumn>{{"b", "b_id"}},
                LeftJoin, EJoinAlgoType::Undefined, false, false);
            auto abcd = std::make_shared<TJoinOptimizerNode>(abd, leaf("c"),
                TVector<TJoinColumn>{{"a", "a_z"}, {"b", "b_x"}}, TVector<TJoinColumn>{{"c", "c_z"}, {"c", "c_x"}},
                InnerJoin, EJoinAlgoType::Undefined, false, false);
            if (!extra.empty()) {
                abcd->LeftJoinKeys.emplace_back("d", extra);
                abcd->RightJoinKeys.emplace_back("c", "c_x");
            }
            auto root = std::make_shared<TJoinOptimizerNode>(abcd, leaf("e"),
                TVector<TJoinColumn>{{"a", "a_id"}}, TVector<TJoinColumn>{{"e", "e_id"}},
                InnerJoin, EJoinAlgoType::Undefined, false, false);
            const auto hints = TOptimizerHints::Parse("JoinOrder(((a c) (b d)) e)");
            auto graph = MakeJoinHypergraph<TSet>(root, hints, false);
            auto fsm = AssignShuffleOrderings(graph);
            TProvider provider;
            auto plan = distribution
                ? TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve(hints)
                : TPropertyJoinSolver(graph, provider, Timeout).Solve(hints);
            return MaterializeJoinTree(graph, plan);
        };

        // At AC LEFT JOIN BD the first comparison with c.x rejects unmatched
        // rows. Since BD enforces b.x = d.x, a second comparison adds nothing.
        for (bool distribution : {false, true}) {
            const auto one = solve({}, distribution);
            const auto two = solve("d_x", distribution);
            const auto& child = static_cast<const TJoinOptimizerNode&>(*two->LeftArg);
            UNIT_ASSERT(child.StatsBeforeFilter);
            UNIT_ASSERT_VALUES_EQUAL(child.StatsBeforeFilter->Nrows, 40);
            UNIT_ASSERT_DOUBLES_EQUAL(child.Stats.Nrows, 4., 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(child.PostJoinConditions.size(), 1);
            UNIT_ASSERT_DOUBLES_EQUAL(child.Stats.ByteSize, one->LeftArg->Stats.ByteSize, 1e-9);
            UNIT_ASSERT_DOUBLES_EQUAL(two->Stats.Nrows, one->Stats.Nrows, 1e-9);
            UNIT_ASSERT_DOUBLES_EQUAL(two->Stats.Cost, one->Stats.Cost, 1e-9);

            const auto independent = solve("d_y", distribution);
            const auto& other = static_cast<const TJoinOptimizerNode&>(*independent->LeftArg);
            UNIT_ASSERT_VALUES_EQUAL(other.PostJoinConditions.size(), 2);
            UNIT_ASSERT_LT(other.Stats.Nrows, child.Stats.Nrows);
        }
    }

    Y_UNIT_TEST(PreoptimizedLeafIsOneVertex) {
        auto leaf = [](const char* name) {
            return std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10));
        };
        auto ab = std::make_shared<TJoinOptimizerNode>(leaf("a"), leaf("b"),
            TVector<TJoinColumn>{{"a", "x"}}, TVector<TJoinColumn>{{"b", "x"}},
            InnerJoin, EJoinAlgoType::MapJoin, false, false);
        ab->Stats = TOptimizerStatistics(BaseTable, 10);
        TGraph graph;
        graph.AddNode(ab);
        graph.AddNode(leaf("c"));
        graph.AddEdge({TSet(1), TSet(2), LeftJoin, false, false, false, {{"a", "y"}}, {{"c", "y"}}});

        TProvider provider;
        const auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve();
        const auto tree = MaterializeJoinTree(graph, plan);
        UNIT_ASSERT(tree->LeftArg == ab);
        UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.front().AttributeName, "y");
    }

    Y_UNIT_TEST(DeferredDistributionReachesParentThroughFilter) {
        TGraph graph;
        const TSet a(1), b(2), c(4), d(8);
        for (auto name : {"a", "b", "c", "d"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10, 2, 80)));
        }
        // The fixed tree joins AC, then B, then D. B.y = C.y filters the
        // LEFT JOIN output. The partition on A.id survives both operators.
        graph.AddEdge({a | b, c, InnerJoin, false, false, true, {{"b", "y"}}, {{"c", "y"}}});
        graph.AddEdge({a, c, InnerJoin, false, false, false, {{"a", "id"}}, {{"c", "id"}}});
        graph.AddEdge({a | c, b, LeftJoin, false, false, false, {{"a", "id"}}, {{"b", "id"}}});
        graph.AddEdge({a | b | c, d, InnerJoin, false, false, false, {{"a", "id"}}, {{"d", "id"}}});
        auto fsm = AssignShuffleOrderings(graph);
        const TDistributionProperty distribution(fsm);
        TProvider provider;
        const auto hints = TOptimizerHints::Parse("JoinType(a c Shuffle) JoinType(a b c Shuffle) JoinType(a b c d Shuffle)");
        auto plan = TPropertyJoinSolver(graph, provider, Timeout).Solve(hints);
        auto tree = MaterializeJoinTree(graph, plan, &distribution);
        auto& child = static_cast<TJoinOptimizerNode&>(*tree->LeftArg);
        const auto id = graph.GetEdge(2).LeftJoinKeysShuffleOrderingIdx;
        UNIT_ASSERT_VALUES_EQUAL(child.PostJoinConditions.size(), 1);
        UNIT_ASSERT(child.StatsBeforeFilter->LogicalOrderings.ContainsShuffle(id));
        UNIT_ASSERT(child.Stats.LogicalOrderings.ContainsShuffle(id));
        UNIT_ASSERT(child.ShuffleLeftSideBy.empty());
        UNIT_ASSERT_VALUES_EQUAL(child.ShuffleRightSideBy.size(), 1);
        UNIT_ASSERT(tree->ShuffleLeftSideBy.empty());
        UNIT_ASSERT_VALUES_EQUAL(tree->ShuffleRightSideBy.size(), 1);
    }

    Y_UNIT_TEST(ParallelPredicatesAcrossBitmapWords) {
        TGraph graph;
        const TSet a(1), b(2), c(4);
        for (auto name : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 10)));
        }
        graph.AddEdge({a, b, InnerJoin, false, false, false, {{"a", "id"}}, {{"b", "id"}}});
        for (size_t i = 0; i < 80; ++i) {
            graph.AddEdge({c, a | b, InnerJoin, false, false, false, {{"c", ToString(i)}}, {{"a", ToString(i)}}});
        }

        struct TCheck : TProvider {
            bool IsJoinApplicable(const TJoinPlan& l, const TJoinPlan&, const TJoinKeyList& left,
                                  const TJoinKeyList& right, EJoinAlgoType algo, EJoinKind) override {
                if (l->Labels().front() == "c") {
                    UNIT_ASSERT_VALUES_EQUAL(left.size(), 80);
                    UNIT_ASSERT_VALUES_EQUAL(right[79].AttributeName, "79");
                    UNIT_ASSERT_VALUES_EQUAL(right[31].RelName, "a");
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(left.size(), 1);
                }
                return algo == EJoinAlgoType::MapJoin;
            }
        } provider;
        auto fsm = AssignShuffleOrderings(graph);
        const auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(Order(plan), "(c,(a,b))");
        auto tree = MaterializeJoinTree(graph, plan);
        UNIT_ASSERT_VALUES_EQUAL(tree->LeftJoinKeys.size(), 80);
    }

    Y_UNIT_TEST(RejectUnplaceableCutBeforeChoosingCheapestPlan) {
        TGraph graph;
        for (auto name : {"a", "b", "c"}) {
            graph.AddNode(std::make_shared<TRelOptimizerNode>(name, TOptimizerStatistics(BaseTable, 1000)));
        }
        graph.GetNodes()[2].RelationOptimizerNode->Stats.Nrows = 1;
        graph.AddEdge({TSet(1), TSet(2), LeftJoin, false, false, false, {{"a", "b"}}, {{"b", "a"}}});
        graph.AddEdge({TSet(1), TSet(4), InnerJoin, false, false, false, {{"a", "c"}}, {{"c", "a"}}});
        // A fixed direction prevents AB -> C from becoming a filter at AC | B.
        graph.AddEdge({TSet(3), TSet(4), InnerJoin, false, false, false, {{"b", "x"}}, {{"c", "x"}}});
        TProvider provider;
        auto fsm = AssignShuffleOrderings(graph);
        auto plan = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT_VALUES_EQUAL(Order(plan), "((a,b),c)");
    }

    Y_UNIT_TEST(CyclicJoinsDeliverAllCrossingEqualities) {
        TRNG rng(42);
        auto graph = MakeGraph(GenerateClique(rng, 4, {.Theta = 2.0}));
        auto fsm = AssignShuffleOrderings(graph);
        TOrderingsStateMachine::TFDSet expected;
        for (const auto& edge : graph.GetEdges()) {
            expected |= edge.FDs;
        }
        TProvider provider;
        const auto best = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
        UNIT_ASSERT(expected.any());
        UNIT_ASSERT(best->Stats.LogicalOrderings.GetFDs() == expected);
    }

    Y_UNIT_TEST(GeneratedConstrainedHypergraphs) {
        struct TCase { unsigned Seed; TString Order; double Cost; };
        const TCase cases[] = {
            {3, "(((C,E),A),((D,B),F))", 1290},
            {11, "(((F,(B,C)),D),(E,A))", 1535},
            {13, "(B,(((A,(C,E)),F),D))", 3290},
            {47, "((C,(B,(A,F))),(E,D))", 1265},
            {57, "(D,(B,(((C,E),A),F)))", 745},
            {89, "(((A,(E,(D,F))),B),C)", 655},
        };
        size_t complexGraphs = 0;
        for (const auto& item : cases) {
            const unsigned seed = item.Seed;
            TRNG rng(seed);
            auto topology = GenerateRandomTree(rng, 6, {.Alpha = 0.2, .Theta = 2.});
            auto tree = ToJoinTree(rng, topology, 0.75);
            RandomizeJoinTypes(rng, tree, {{InnerJoin, 0.5}, {LeftJoin, 0.3}, {LeftSemi, 0.2}});
            auto graph = MakeJoinHypergraph<TSet>(std::static_pointer_cast<TJoinOptimizerNode>(tree), {}, false);
            complexGraphs += AnyOf(graph.GetEdges(), [](const auto& edge) { return !edge.IsSimple(); });
            for (size_t i = 0; i < graph.GetNodes().size(); ++i) {
                const double rows = 5 * (i + 1);
                graph.GetNodes()[i].RelationOptimizerNode->Stats = TOptimizerStatistics(BaseTable, rows, 2, 8 * rows);
            }
            TProvider provider;
            auto fsm = AssignShuffleOrderings(graph);
            for (bool distribution : {false, true}) {
                auto plan = distribution
                    ? TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve()
                    : TPropertyJoinSolver(graph, provider, Timeout).Solve();
                UNIT_ASSERT_VALUES_EQUAL(Order(plan), item.Order);
                UNIT_ASSERT_VALUES_EQUAL(plan->Stats.Cost, item.Cost);
            }
        }
        UNIT_ASSERT_GT(complexGraphs, 0);
    }

    Y_UNIT_TEST(GeneratedPlans) {
        struct TCase {
            decltype(&GeneratePath) Generate;
            unsigned Size;
            TString ClassicOrder;
            double ClassicCost;
            TString PartitionedOrder;
            double PartitionedCost;
        };
        // Captured by running the original classic and SE solvers on the same
        // generated graphs. A different order must strictly improve total cost.
        const TCase cases[] = {
            {GeneratePath, 4, "((2,(1,0)),3)", 285, "((2,(1,0)),3)", 330},
            {GeneratePath, 6, "((5,4),((2,(1,0)),3))", 4505, "((5,4),((2,(1,0)),3))", 4695},
            {GeneratePath, 8, "(((6,5),7),((4,3),(2,(1,0))))", 207775, "(((6,5),7),((3,4),(2,(1,0))))", 208682.5},
            {GenerateStar, 4, "((2,(1,0)),3)", 285, "((2,(1,0)),3)", 330},
            {GenerateStar, 6, "((((2,(1,0)),3),4),5)", 5315, "((((2,(1,0)),3),4),5)", 5490},
            {GenerateStar, 8, "((((((2,(1,0)),3),4),5),6),7)", 261065, "((((((2,(1,0)),3),4),5),6),7)", 261502.5},
            {GenerateRing, 4, "((2,(1,0)),3)", 285, "((2,(1,0)),3)", 330},
            {GenerateRing, 6, "((5,4),((2,(1,0)),3))", 4505, "((5,4),((2,(1,0)),3))", 4695},
            {GenerateRing, 8, "(((5,4),6),((7,(1,0)),(3,2)))", 207510, "(((5,4),6),((7,(1,0)),(2,3)))", 208700},
            {GenerateClique, 4, "((2,(1,0)),3)", 285, "((2,(1,0)),3)", 330},
            {GenerateClique, 6, "((5,4),((2,(1,0)),3))", 4505, "(((2,(1,0)),4),(5,3))", 4700},
            {GenerateClique, 8, "(((4,3),(5,(1,0))),((6,2),7))", 207400, "(((6,4),(3,1)),((5,(2,0)),7))", 208435},
            {GenerateRandomTree, 4, "((3,1),(2,0))", 310, "((3,1),(2,0))", 365},
            {GenerateRandomTree, 6, "(((4,1),5),((3,0),2))", 4685, "(((4,1),5),((3,0),2))", 4885},
            {GenerateRandomTree, 8, "((((6,0),4),(3,1)),((5,2),7))", 207555, "((((6,0),4),(3,1)),((5,2),7))", 209870},
        };
        for (const auto& item : cases) {
            TRNG rng(42);
            auto graph = MakeGraph(item.Generate(rng, item.Size, {.Alpha = 0.2, .Theta = 2.0}));
            auto fsm = AssignShuffleOrderings(graph);
            TProvider provider;
            for (const bool partitioned : {false, true}) {
                provider.MapSurcharge = partitioned ? 3.5 : 0.;
                if (partitioned) {
                    for (const auto& e : graph.GetEdges()) {
                        auto& state = graph.GetNodes()[GetLowestSetBit(e.Left)].RelationOptimizerNode->Stats.LogicalOrderings;
                        if (!state.HasState()) {
                            state = fsm.CreateState(e.LeftJoinKeysShuffleOrderingIdx);
                        }
                    }
                }
                auto classic = TPropertyJoinSolver(graph, provider, Timeout).Solve();
                UNIT_ASSERT_VALUES_EQUAL(Order(classic), item.ClassicOrder);
                UNIT_ASSERT_VALUES_EQUAL(classic->Stats.Cost, item.ClassicCost);
                auto dist = TPropertyJoinSolver(graph, provider, Timeout, TDistributionProperty(fsm)).Solve();
                const auto oldCost = partitioned ? item.PartitionedCost : item.ClassicCost;
                UNIT_ASSERT_LE(dist->Stats.Cost, oldCost);
                if (dist->Stats.Cost == oldCost) {
                    UNIT_ASSERT_VALUES_EQUAL(Order(dist), partitioned ? item.PartitionedOrder : item.ClassicOrder);
                }
            }
        }
    }
}
} // namespace
} // namespace NKikimr::NKqp
