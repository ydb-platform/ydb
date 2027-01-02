#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_make_join_hypergraph.h>
#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_context.h>
#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_format.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace_columns.h>
#include <ydb/core/kqp/opt/rbo/html_log/cpp/optimizer_trace_output.h>
#include <ydb/core/kqp/opt/rbo/html_log/kqp_rbo_trace_request.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_cbo.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace_output.h>
#include <ydb/core/kqp/opt/rbo/rules/kqp_cbo_trees.h>
#include <ydb/core/kqp/opt/rbo/rules/traces/kqp_cbo_trace.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_rule_trace.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_test_helpers.h>

#include <algorithm>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpRboCboTrace) {
    Y_UNIT_TEST(ExecutionDecisionsAreIndependentOfDisplayedEstimates) {
        const auto meta = MakeHtmlTraceMetadata("Trace");
        const auto& fields = meta.comparisonFields.value();
        for (const auto* key : {"LeftShuffleBy", "RightShuffleBy", "Exchanges", "LeftExchange", "RightExchange",
                                "JoinImplementation", "OrderEnforcer", "BlockEngine", "Replication", "InputOrder",
                                "LookupStrategy", "OlapProgram", "Bindings", "Program", "WindowOrder", "HashFunction",
                                "LeftHash", "RightHash", "UseSpilling", "SourceStage", "SinkSettings",
                                "GeneratedColumns", "LookupSettings"}) {
            UNIT_ASSERT_C(std::find(fields.begin(), fields.end(), key) != fields.end(), key);
        }
        for (const auto* key : {"ShuffledBy", "ERows", "EBytes", "Cost", "Selectivity", "Stage", "OutputColumns", "LiveOut"}) {
            UNIT_ASSERT_C(std::find(fields.begin(), fields.end(), key) == fields.end(), key);
        }
        for (const auto* key : {"HashFunction", "LeftHash", "RightHash"}) {
            UNIT_ASSERT_C(std::any_of(meta.fieldDefinitions.begin(), meta.fieldDefinitions.end(), [&](const auto& field) {
                return field.key == key && field.inlineDiff;
            }), key);
        }
        UNIT_ASSERT(meta.pinnedFieldPresets.empty());
        UNIT_ASSERT_VALUES_EQUAL(meta.pinnedFields.at(0), "ERows");
        UNIT_ASSERT_VALUES_EQUAL(meta.pinnedFields.at(1), "EBytes");
    }

    Y_UNIT_TEST(GlobalSnapshotsSkipOnlyUnchangedDecisionsWithinOneRoot) {
        TRBOTraceLog log;
        std::vector<std::string> series;
        log.Configure([&](const std::string&, optimizer_trace::Tile tile) {
            series.push_back(tile.series);
            return true;
        });
        auto plan = [](const std::string& prefix, bool extra, std::string estimate, std::string shuffle) {
            auto names = std::make_shared<optimizer_trace::TextBindings>();
            names->prefix = prefix;
            if (extra) names->rows.push_back({"b", "%2", "b"});
            const auto token = prefix + std::to_string(names->rows.size()) + ";";
            names->rows.push_back({"a", "%1", "a"});
            optimizer_trace::Node node{.id = "join", .op = "Join", .label = "Join " + token};
            node.fields.emplace_back("ERows", estimate);
            node.fields.emplace_back("ShuffledBy", estimate);
            if (!shuffle.empty()) node.fields.emplace_back("LeftShuffleBy", shuffle);
            auto tile = optimizer_trace::Tile::tree("Step", std::move(node));
            tile.bindings = std::move(names);
            return tile;
        };
        log.StartPlan(0);
        log.SubmitPlan(plan("first:", false, "10", ""));
        log.SubmitPlan(plan("second:", true, "20", ""), true);
        UNIT_ASSERT_VALUES_EQUAL(series.size(), 1);
        log.SubmitPlan(plan("third:", false, "10", "%1"), true);
        UNIT_ASSERT_VALUES_EQUAL(series.size(), 2);
        // An applied rule may have additional information even with the same plan.
        log.SubmitPlan(plan("other:", true, "20", "%1"));
        UNIT_ASSERT_VALUES_EQUAL(series.size(), 3);
        log.StartPlan(1);
        log.SubmitPlan(plan("last:", false, "20", "%1"), true);
        UNIT_ASSERT_VALUES_EQUAL(series.size(), 4);
        UNIT_ASSERT_UNEQUAL(series.front(), series.back());
    }

    Y_UNIT_TEST(ShuffleDecisionsUseTheColumnIdsBehindDictionarySlots) {
        TRBOTraceLog log;
        size_t snapshots = 0;
        log.Configure([&](const std::string&, optimizer_trace::Tile) { ++snapshots; return true; });
        log.StartPlan(0);
        const auto submit = [&](bool reversed, size_t slot) {
            auto names = std::make_shared<optimizer_trace::TextBindings>();
            names->prefix = "%token_";
            names->rows = {{{"a", "%1", "first"}}, {{"b", "%2", "second"}}};
            if (reversed) std::swap(names->rows[0], names->rows[1]);
            optimizer_trace::Node join{.id = "join", .op = "Join"};
            auto& field = join.fields.emplace_back("LeftShuffleBy");
            field.describeMembers = false;
            field.members = {slot};
            auto tile = optimizer_trace::Tile::tree("Step", std::move(join));
            tile.bindings = std::move(names);
            log.SubmitPlan(std::move(tile), true);
        };
        submit(false, 0);
        submit(true, 1);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
        submit(false, 1);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 2);
    }

    Y_UNIT_TEST(GlobalSnapshotsKeepStageChangesAndIgnoreLocalNumbering) {
        using namespace optimizer_trace;
        TRBOTraceLog log;
        size_t snapshots = 0;
        log.Configure([&](const std::string&, Tile) { ++snapshots; return true; });
        log.StartPlan(0);
        auto submit = [&](bool renumber, bool regroup, const std::string& hash) {
            optimizer_trace::Node root{.id = "join", .op = "Join"};
            root.children.emplace_back("a", "Read", "Read a");
            root.children.emplace_back("b", "Read", "Read b");
            auto tile = Tile::tree("Step", std::move(root));
            Graph graph;
            graph.comparisonKey = "Stages";
            const std::string from = renumber ? "8" : "1", to = renumber ? "4" : "2";
            graph.nodes.emplace_back(from, "S" + from).targets.push_back(Target::node("a"));
            graph.nodes.emplace_back(to, "S" + to).targets.push_back(Target::node("join"));
            graph.nodes[regroup ? 1 : 0].targets.push_back(Target::node("b"));
            graph.edges.emplace_back("edge-" + from, from, to, "HashShuffle", hash);
            graph.edges.emplace_back("edge-" + to, from, to, "Map", "reuse");
            if (renumber) {
                std::reverse(graph.nodes.begin(), graph.nodes.end());
                std::reverse(graph.edges.begin(), graph.edges.end());
            }
            TraceTab(tile, "Stages").widgets.emplace_back(GraphWidget{"", std::move(graph)});
            log.SubmitPlan(std::move(tile), true);
        };
        submit(false, false, "HashV1");
        submit(true, false, "HashV1");
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
        submit(true, false, "HashV2");
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 2);
        submit(true, true, "HashV2");
        submit(false, true, "HashV2");
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 3);
    }

    Y_UNIT_TEST(OutputSchemaKeepsLineageAndChangesNullabilityAtALeftJoin) {
        NTests::TIdTestContext f;
        auto& ctx = f.ExprCtx;
        const auto a = f.Id("left"), b = f.Id("right");
        auto left = f.Read({a}), right = f.Read({b});
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Left", TJoinIUs{{a, b}});
        const auto* key = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        const auto* before = ctx.MakeType<TItemExprType>(ctx.GetIndexAsString(b), key);
        const auto* after = ctx.MakeType<TItemExprType>(ctx.GetIndexAsString(b), ctx.MakeType<TOptionalExprType>(key));
        right->Type = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(
            TVector<const TItemExprType*>{before}));
        join->Type = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(
            TVector<const TItemExprType*>{ctx.MakeType<TItemExprType>(ctx.GetIndexAsString(a), key), after}));
        f.Props.ColumnLineage.Add(b, {.SourceAlias = "r", .ColumnName = "key", .Relation = 1});
        auto root = f.Root(join, {});
        TTraceOperatorIds ids;
        TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
        const auto plan = BuildPlanNodeFromRoot(*root, ctx, 0, state);
        const auto rightColumn = [&](const auto& op) {
            const auto& field = op.fields.at(0);
            UNIT_ASSERT_VALUES_EQUAL(field.key, "OutputColumns");
            return state.Bindings->descriptions.at(field.members.back());
        };
        UNIT_ASSERT_VALUES_EQUAL(rightColumn(plan), "Optional<Uint64> · /r#1/key");
        UNIT_ASSERT_VALUES_EQUAL(rightColumn(plan.children.at(1)), "Uint64 · /r#1/key");
        state.FinishSnapshot();
        const auto& symbols = state.Bindings->symbols->rows;
        UNIT_ASSERT_VALUES_EQUAL(symbols.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(symbols.at(1).definition, plan.children.at(1).id);
        UNIT_ASSERT_VALUES_EQUAL(symbols.at(1).detail, "Uint64");
        UNIT_ASSERT_VALUES_EQUAL(symbols.at(0).definition, plan.children.at(0).id);
        UNIT_ASSERT(symbols.at(0).detail.empty());
    }

    Y_UNIT_TEST(DuplicateProducersCannotBecomeArbitraryJumpTargets) {
        NTests::TIdTestContext f;
        const auto a = f.Id("key");
        TTraceOperatorIds ids;
        TTraceBuildState state(ids, f.Props.InfoUnitRegistry);
        state.BindName(a);
        state.Define(a, "op-2", "String");
        state.Define(a, "op-9", "String");
        state.FinishSnapshot();
        const auto& symbols = state.Bindings->symbols->rows;
        UNIT_ASSERT_VALUES_EQUAL(symbols.size(), 1);
        UNIT_ASSERT(symbols.front().definition.empty());
        UNIT_ASSERT(symbols.front().detail.empty());
    }

    Y_UNIT_TEST(UnionOrderAndLookupStrategySurviveCapture) {
        NTests::TIdTestContext f;
        const auto a = f.Id("left"), b = f.Id("right"), key = f.Id("key"), value = f.Id("value");
        const auto left = f.Read({a});
        const auto rows = f.Union(left, f.Read({b}), {{key, a, b}});
        auto lookup = MakeIntrusive<TOpTableLookup>(rows, f.Pos, left->TableCallable,
            TUnorderedIUs{value}, TOpTableLookup::TLookupKeys{{key, "storage_key"}});
        auto root = f.Root(lookup, {});
        TTraceOperatorIds ids;
        const auto snapshot = [&]() {
            TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
            return BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        };
        const auto before = snapshot();
        UNIT_ASSERT_STRING_CONTAINS(before.label, "storage_key");
        UNIT_ASSERT_VALUES_EQUAL(before.children.at(0).label, "UnionAll");
        UNIT_ASSERT(std::any_of(before.children.at(0).fields.begin(), before.children.at(0).fields.end(),
            [](const auto& field) { return field.key == "Bindings" && field.value.find("←") != std::string::npos; }));
        rows->Ordered = true;
        lookup->Strategy = ELookupStrategy::LookupRowsWithMaterializedKeys;
        const auto after = snapshot();
        UNIT_ASSERT_VALUES_EQUAL(after.children.at(0).label, "UnionAll (ordered)");
        UNIT_ASSERT(std::any_of(after.fields.begin(), after.fields.end(), [](const auto& field) {
            return field.key == "LookupStrategy" && field.value == "materialize keys";
        }));
    }

    Y_UNIT_TEST(AnElidedPredicateStillHasAnExecutionValue) {
        const auto plan = [](const TString& middle) {
            NTests::TIdTestContext f;
            const auto a = f.Id("a");
            const auto value = TString(96, 'a') + middle + TString(96, 'b');
            auto filter = MakeIntrusive<TOpFilter>(f.Read({a}), f.Pos,
                MakeBinaryPredicate("==", f.Column(a), MakeConstant("String", value, f.Pos, &f.ExprCtx)));
            auto root = f.Root(filter, {});
            TTraceOperatorIds ids;
            TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
            return BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        };
        const auto a = plan("first");
        const auto b = plan("other");
        UNIT_ASSERT_VALUES_EQUAL(a.label, b.label);
        const auto full = [](const auto& node) {
            for (const auto& field : node.fields) if (field.key == "Program") return field.value;
            return std::string();
        };
        UNIT_ASSERT_STRING_CONTAINS(full(a), "first");
        UNIT_ASSERT_STRING_CONTAINS(full(b), "other");
    }

    Y_UNIT_TEST(TraceBindingsDoNotChangeExplainNames) {
        TInfoUnitRegistry registry;
        const auto id = registry.Add(TInfoUnit("orders.alias", "unit price"));
        registry.FinalizeDisplayNames({id});
        const auto display = NExplain::FormatColumn(registry, id);
        UNIT_ASSERT_VALUES_EQUAL(display, "`orders.alias`.`unit price`");

        NTests::TIdTestContext f;
        const auto expr = f.Column(id);
        const auto debugName = registry.GetDebugName(id);
        TExplainContext normal;
        TExplainContext binding(false, [](const TInfoUnitRegistry&, ui32) { return TString("binding"); });
        UNIT_ASSERT_VALUES_EQUAL(normal.FormatExpression(expr, registry), display);
        UNIT_ASSERT_VALUES_EQUAL(binding.FormatExpression(expr, registry), "binding");
        UNIT_ASSERT_VALUES_EQUAL(NExplain::FormatColumn(registry, id), display);
        UNIT_ASSERT_VALUES_EQUAL(registry.GetDebugName(id), debugName);
        UNIT_ASSERT_VALUES_EQUAL(normal.FormatExpression(expr, registry), display);
    }

    Y_UNIT_TEST(DisabledLoggingIsOnePointerAndSkipsAllWork) {
        static_assert(sizeof(TRBOTraceLog) == sizeof(void*));
        TRBOTraceLog log;
        bool built = false;
        log.Capture([&] { built = true; });
        UNIT_ASSERT(!built);
        UNIT_ASSERT(!log.ForceTypes());
        UNIT_ASSERT(!log.CurrentRuleTile());
    }

    Y_UNIT_TEST(TraceErrorsStopOnlyCapture) {
        NTests::TIdTestContext f;
        auto& log = f.RboCtx.TraceLog;
        auto root = f.Root(f.Read({f.Id("key")}), {});
        size_t snapshots = 0;
        log.Configure([&](const auto&, auto) { ++snapshots; return true; });
        SubmitInitialPlanTrace(*root, f.RboCtx, 0);
        {
            TRuleTraceAttempt attempt(f.RboCtx, "Rule");
            log.AddPostBuildEnricher([](auto&, auto&) { throw yexception() << "Broken extension"; });
            attempt.Submit(*root, "Group", true);
        }
        UNIT_ASSERT(!log.NeedToLog());
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
        SubmitFinalPlanTrace(*root, f.RboCtx);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
        log.Configure([](const auto&, auto) -> bool { throw yexception() << "Broken destination"; });
        SubmitInitialPlanTrace(*root, f.RboCtx, 0);
        UNIT_ASSERT(!log.NeedToLog());
    }

    Y_UNIT_TEST(FailedSnapshotKeepsCheckpointWithoutReportingCompletion) {
        using optimizer_trace::TraceEvent;
        NTests::TIdTestContext f;
        auto root = f.Root(f.Read({f.Id("key")}), {});
        TRboTraceRequest request;
        TVector<TraceEvent> markers;
        request.Observer = [&](TraceEvent event, std::string_view) {
            if (event != TraceEvent::Record) markers.push_back(event);
            return true;
        };
        {
            TRBOTraceOutput output(f.RboCtx, &request);
            SubmitInitialPlanTrace(*root, f.RboCtx, 0);
            TRuleTraceAttempt attempt(f.RboCtx, "Fail");
            f.RboCtx.TraceLog.AddPostBuildEnricher([](auto&, auto&) { throw yexception() << "Broken extension"; });
            attempt.Submit(*root, "Group", true);
            output.Flush();
        }
        UNIT_ASSERT_VALUES_EQUAL(markers.size(), 2);
        UNIT_ASSERT(markers[0] == TraceEvent::Begin);
        UNIT_ASSERT(markers[1] == TraceEvent::Checkpoint);
    }

    Y_UNIT_TEST(TraceReleasesRemovedOperatorsAndDoesNotRecycleIds) {
        NTests::TIdTestContext f;
        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const auto&, auto) { return true; });
        const auto key = f.Id("key");
        auto root = f.Root(f.Read({key}), {});
        const auto render = [&] {
            auto state = log.BuildState(root->PlanProps.InfoUnitRegistry);
            const auto node = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
            state.FinishSnapshot();
            UNIT_ASSERT_VALUES_EQUAL(state.OperatorIds.Visible.size(), 1);
            return node.id;
        };
        const auto first = render();
        UNIT_ASSERT_VALUES_EQUAL(first, render());
        root->GetInput() = f.Read({key});
        UNIT_ASSERT_UNEQUAL(first, render());
        log.StartPlan(1);
        auto state = log.BuildState(root->PlanProps.InfoUnitRegistry);
        UNIT_ASSERT(state.OperatorIds.Visible.empty());
    }

    Y_UNIT_TEST(ReadOnlyColumnsAgreeWithTheOptimizersComputedProperties) {
        // The observer also runs between property passes. Cross-check its
        // projection on a fully bound plan using the ordinary operator API.
        for (const TString& kind : {TString("Inner"), TString("LeftOnly"), TString("RightSemi")}) {
            NTests::TIdTestContext f;
            const auto a = f.Id("a"), b = f.Id("b"), key = f.Id("key"), mapped = f.Id("mapped");
            auto rows = f.Union(f.Read({a}), f.Read({b}), {{key, a, b}});
            auto map = f.Copies(rows, {{mapped, key}});
            auto filter = MakeIntrusive<TOpFilter>(map, f.Pos, f.Column(mapped));
            auto hub = TReplicate::Create(filter, f.Pos, f.Props.InfoUnitRegistry);
            auto first = hub->AddOutput();
            auto second = hub->AddOutput();
            const auto other = *second->GetRebindings().Find(mapped);
            auto join = MakeIntrusive<TOpJoin>(first, second, f.Pos, kind, TJoinIUs{{mapped, other}});
            const auto order = kind == "RightSemi" ? other : mapped;
            auto sort = MakeIntrusive<TOpSort>(join, f.Pos, TSortIUs{{order, {true, true}}});
            auto limit = MakeIntrusive<TOpLimit>(sort, f.Pos, f.Constant(), EOpPhase::Undefined);
            auto root = f.Root(limit, {});

            TTraceColumns snapshot;
            for (const auto& item : *root) {
                auto& op = *item.Current;
                const auto& outputs = snapshot.Outputs(op);
                const auto used = TTraceColumns::UsedBy(op, root->PlanProps);
                UNIT_ASSERT_C(outputs == op.GetOutputIUs(), op.GetExplainName() << " " << kind);
                UNIT_ASSERT_C(used == op.GetUsedIUs(root->PlanProps), op.GetExplainName() << " " << kind);
            }
        }
    }

    Y_UNIT_TEST(TraceDoesNotRefreshReplicateOrBindPlanExpressions) {
        NTests::TIdTestContext f;
        const auto key = f.Id("key");
        const auto late = f.Id("late");
        const auto projected = f.Id("projected");
        auto read = f.Read({key});
        auto hub = TReplicate::Create(read, f.Pos, f.Props.InfoUnitRegistry);
        auto first = hub->AddOutput();
        auto second = hub->AddOutput();
        const auto original = second->GetOutputIUs();
        auto map = f.Copies(second, {{projected, *second->GetRebindings().Find(key)}});
        auto root = f.Root(map, {});
        auto& registry = root->PlanProps.InfoUnitRegistry;
        read->GetColumns().Add(late);
        map->Props.OutputIUs.reset();
        const auto& expr = map->GetMapElements().Find(projected)->GetExpression();
        expr.BindPlanProps(nullptr);
        const size_t count = registry.Size();

        TTraceOperatorIds ids;
        TTraceBuildState state(ids, registry);
        state.Bindings->prefix = "%unit_";
        const auto tile = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        UNIT_ASSERT_VALUES_EQUAL(registry.Size(), count);
        UNIT_ASSERT(!second->GetKnownRebindings().Find(late));
        UNIT_ASSERT(second->Props.OutputIUs && *second->Props.OutputIUs == original);
        UNIT_ASSERT(!map->Props.OutputIUs);
        UNIT_ASSERT(!expr.PlanProps);
        UNIT_ASSERT_VALUES_EQUAL(tile.children.at(0).fields.front().members.size(), original.Size());
        UNIT_ASSERT_STRING_CONTAINS(tile.children.at(0).label, "%unit_");
        UNIT_ASSERT(first->IsPrimary());
    }

    Y_UNIT_TEST(QueryEngineAndReplicationChangeWithoutAnOperatorRewrite) {
        NTests::TIdTestContext f;
        const auto key = f.Id("key");
        auto hub = TReplicate::Create(f.Read({key}), f.Pos, f.Props.InfoUnitRegistry);
        auto sort = MakeIntrusive<TOpSort>(hub->AddOutput(), f.Pos, TSortIUs{{key, {true, true}}});
        auto root = f.Root(sort, {});
        auto field = [](const auto& node, const char* key) {
            for (const auto& item : node.fields) if (item.key == key) return item.value;
            return std::string();
        };
        std::vector<optimizer_trace::Node> snapshots;
        f.RboCtx.TraceLog.Configure([&](const std::string&, optimizer_trace::Tile tile) {
            snapshots.push_back(std::move(std::get<optimizer_trace::Node>(tile.body)));
            return true;
        });
        f.RboCtx.TypeCtx.BlockEngineMode = NYql::EBlockEngineMode::Auto;
        SubmitFinalPlanTrace(*root, f.RboCtx);
        f.RboCtx.TypeCtx.BlockEngineMode = NYql::EBlockEngineMode::Disable;
        hub->Mode = TReplicate::EMode::MaterializeInput;
        sort->InputOrdered = true;
        SubmitFinalPlanTrace(*root, f.RboCtx);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(snapshots[0].id, snapshots[1].id);
        UNIT_ASSERT_VALUES_EQUAL(field(snapshots[0], "BlockEngine"), "auto");
        UNIT_ASSERT_VALUES_EQUAL(field(snapshots[1], "BlockEngine"), "disable");
        UNIT_ASSERT_VALUES_EQUAL(field(snapshots[0].children.at(0), "Replication"), "channels");
        UNIT_ASSERT_VALUES_EQUAL(field(snapshots[1].children.at(0), "Replication"), "materialize input");
        UNIT_ASSERT_VALUES_EQUAL(field(snapshots[1], "InputOrder"), "ordered per task");
    }

    Y_UNIT_TEST(ColumnBindingsHaveStableExpressionCost) {
        NTests::TIdTestContext f;
        TUnorderedIUs columns;
        for (size_t i = 0; i < 12; ++i) {
            columns.Add(f.Id(TStringBuilder() << "column_" << i));
        }
        auto root = f.Root(f.Read(columns), {});
        size_t width = 0;
        size_t snapshots = 0;
        f.RboCtx.TraceLog.Configure([&](const std::string&, optimizer_trace::Tile tile) {
            UNIT_ASSERT(tile.bindings);
            const auto& prefix = tile.bindings->prefix;
            const auto& label = std::get<optimizer_trace::Node>(tile.body).label;
            size_t n = 0;
            for (auto pos = label.find(prefix); pos != std::string::npos; pos = label.find(prefix, pos + prefix.size())) {
                const auto end = label.find(';', pos);
                UNIT_ASSERT_UNEQUAL(end, std::string::npos);
                if (!width) width = end - pos;
                UNIT_ASSERT_VALUES_EQUAL(end - pos, width);
                ++n;
            }
            UNIT_ASSERT_VALUES_EQUAL(n, 12);
            const auto& symbols = tile.bindings->symbols.value().rows;
            UNIT_ASSERT_VALUES_EQUAL(symbols.size(), n);
            for (const auto& symbol : symbols) {
                UNIT_ASSERT_VALUES_EQUAL(symbol.definition, std::get<optimizer_trace::Node>(tile.body).id);
            }
            ++snapshots;
            return true;
        });
        for (size_t i = 0; i < 3; ++i) {
            TRuleTraceAttempt attempt(f.RboCtx, "Read");
            attempt.Submit(*root, "Plan", true);
        }
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 3);
    }

    Y_UNIT_TEST(CaptureDoesNotRequestAdditionalAnalysisPasses) {
        NTests::TIdTestContext f;
        auto root = f.Root(f.Read({f.Id("key")}), {});
        auto& op = *root->GetInput();
        size_t snapshots = 0;
        f.RboCtx.TraceLog.Configure([&](const std::string&, optimizer_trace::Tile tile) {
            const auto& node = std::get<optimizer_trace::Node>(tile.body);
            UNIT_ASSERT_VALUES_EQUAL(tile.bindings->symbols->rows.size(), 1);
            UNIT_ASSERT(tile.bindings->symbols->rows.front().detail.empty());
            for (const auto& field : node.fields) {
                UNIT_ASSERT(field.key != "ERows" && field.key != "LiveOut" && field.key != "EBytes");
            }
            ++snapshots;
            return true;
        });
        SubmitInitialPlanTrace(*root, f.RboCtx, 0);
        TRuleTraceAttempt attempt(f.RboCtx, "Test");
        attempt.Submit(*root, "Plan", true);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 2);
        UNIT_ASSERT(!op.Type && !op.Props.Analysis.LiveOut && !op.Props.Metadata && !op.Props.Statistics);
    }

    Y_UNIT_TEST(AnAbandonedAttemptAndClosedSinkReleaseTheLog) {
        NTests::TIdTestContext f;
        auto& log = f.RboCtx.TraceLog;
        auto root = f.Root(f.Read({f.Id("key")}), {});
        size_t snapshots = 0;
        log.Configure([&](const std::string&, optimizer_trace::Tile) {
            ++snapshots;
            return false;
        });
        {
            TRuleTraceAttempt attempt(f.RboCtx, "Abandoned");
            UNIT_ASSERT(log.CurrentRuleTile());
            log.AddPostBuildEnricher([](auto&, const auto&) { UNIT_FAIL("Abandoned enricher ran"); });
        }
        UNIT_ASSERT(!log.CurrentRuleTile());
        for (size_t i = 0; i < 3; ++i) {
            TRuleTraceAttempt attempt(f.RboCtx, "Read");
            attempt.Submit(*root, "Plan", true);
            UNIT_ASSERT(!log.NeedToLog());
        }
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);
    }

    Y_UNIT_TEST(JoinLabelsFollowPhysicalAssignment) {
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b");
        auto join = MakeIntrusive<TOpJoin>(f.Read({a}), f.Read({b}), f.Pos, "Inner", TJoinIUs{{a, b}});
        auto root = f.Root(join, {});
        TTraceOperatorIds ids;
        const auto snapshot = [&]() {
            TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
            return BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        };
        const auto logical = snapshot();
        UNIT_ASSERT_VALUES_EQUAL(logical.overviewLabel, "⋈ Inner");
        UNIT_ASSERT_VALUES_EQUAL(logical.children.at(0).overviewLabel, "Read table");
        UNIT_ASSERT_STRING_CONTAINS(logical.label, " = ");

        join->Props.JoinAlgo = EJoinAlgoType::MapJoin;
        const auto selected = snapshot();
        UNIT_ASSERT_STRING_CONTAINS(selected.label, "InnerJoin (Map)");
        UNIT_ASSERT_VALUES_EQUAL(selected.overviewLabel, "⋈ Map");
        UNIT_ASSERT_VALUES_EQUAL(selected.id, logical.id);

        join->Props.UseBlockHashJoin = true;
        const auto physical = snapshot();
        UNIT_ASSERT_STRING_CONTAINS(physical.label, "InnerJoin (BlockHash)");
        UNIT_ASSERT_VALUES_EQUAL(physical.overviewLabel, "⋈ BlockHash");
        UNIT_ASSERT(std::any_of(physical.fields.begin(), physical.fields.end(), [](const auto& field) {
            return field.key == "JoinAlgo" && field.value == "Map";
        }));
    }

    Y_UNIT_TEST(KeylessJoinLabelsFollowPhysicalBuilderAndStageAssignment) {
        const auto check = [](const TString& kind, bool blocks, const std::string& strategy, const std::string& implementation) {
            NTests::TIdTestContext f;
            const auto a = f.Id("a"), b = f.Id("b");
            auto join = MakeIntrusive<TOpJoin>(f.Read({a}), f.Read({b}), f.Pos, kind, TJoinIUs{});
            join->Props.JoinAlgo = EJoinAlgoType::GraceJoin;
            join->Props.UseBlockHashJoin = blocks;
            auto root = f.Root(join, {});
            TTraceOperatorIds ids;
            TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
            const auto plan = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
            UNIT_ASSERT_STRING_CONTAINS(plan.label, implementation);
            UNIT_ASSERT_STRING_CONTAINS(plan.overviewLabel, implementation);
            UNIT_ASSERT(std::any_of(plan.fields.begin(), plan.fields.end(), [&](const auto& field) {
                return field.key == "JoinAlgo" && field.value == strategy;
            }));
            UNIT_ASSERT(std::any_of(plan.fields.begin(), plan.fields.end(), [&](const auto& field) {
                return field.key == "JoinImplementation" && field.value == implementation;
            }));
        };
        check("Cross", true, "Broadcast", "BlockHash");
        check("Cross", false, "Broadcast", "FlatMap");
        check("Full", true, "Single task", "BlockHash");
    }

    Y_UNIT_TEST(StageLinksIdentifyParallelInputs) {
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b");
        auto left = f.Read({a}), right = f.Read({b});
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Inner", TJoinIUs{{a, b}});
        auto root = f.Root(join, {});
        auto& props = root->PlanProps;
        auto& graph = props.StageGraph;
        const auto& source = graph.AddStage();
        const auto& sink = graph.AddStage();
        left->Props.StageId = right->Props.StageId = source.Id();
        join->Props.StageId = sink.Id();
        // Reverse connection order to distinguish a binding from a stage pair.
        for (ui32 input : {1u, 0u}) {
            const auto& edge = graph.Connect(source, sink, MakeIntrusive<TMapConnection>(graph.AllocateOutput(source)));
            props.BindStageInput(*join, input, edge);
        }

        TTraceOperatorIds ids;
        TTraceBuildState state(ids, root->PlanProps.InfoUnitRegistry);
        const auto plan = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        for (const auto& [_, targets] : state.OperatorTargets) {
            UNIT_ASSERT_VALUES_EQUAL(targets.size(), 1);
            UNIT_ASSERT(targets.front().kind == optimizer_trace::Target::Kind::Node);
        }
        auto tile = optimizer_trace::Tile::tree("Plan", plan);
        AddPlanWidgets(tile, *root, state);
        const auto& widget = tile.info.value().tabs.at(0).widgets.at(0);
        const auto& diagram = std::get<optimizer_trace::GraphWidget>(widget.body).graph;
        for (const auto* key : {"LeftExchange", "RightExchange"}) {
            UNIT_ASSERT_C(std::any_of(plan.fields.begin(), plan.fields.end(), [&](const auto& field) {
                const auto* expected = field.key == "LeftExchange" ? "Map · output 1" : "Map · output 0";
                return field.key == key && field.value == expected;
            }), key);
        }
        UNIT_ASSERT_VALUES_EQUAL(diagram.nodes.at(0).targets.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(diagram.comparisonKey, "Stages");
        UNIT_ASSERT(diagram.nodes.at(0).text.find("Stage ") == std::string::npos);
        UNIT_ASSERT_STRING_CONTAINS(diagram.nodes.at(0).text, "Read table");
        UNIT_ASSERT_VALUES_EQUAL(diagram.nodes.at(0).title, "S" + diagram.nodes.at(0).id);
        UNIT_ASSERT_VALUES_EQUAL(diagram.edges.size(), 2);
        for (size_t i = 0; i < 2; ++i) {
            const auto& edge = diagram.edges.at(i);
            UNIT_ASSERT_VALUES_EQUAL(edge.targets.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(edge.text, "output " + std::to_string(i));
            UNIT_ASSERT_VALUES_EQUAL(edge.primaryTarget.value().nodeId, plan.children.at(1 - i).id);
            UNIT_ASSERT_VALUES_EQUAL(edge.targets.at(0).nodeId, plan.children.at(1 - i).id);
            UNIT_ASSERT_VALUES_EQUAL(edge.targets.at(1).nodeId, plan.id);
        }
    }

    Y_UNIT_TEST(ReusedPartitionKeysBelongToAnEdgeOfOnePlan) {
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b");
        auto left = f.Read({a}), right = f.Read({b});
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Inner", TJoinIUs{{a, b}});
        auto root = f.Root(join, {});
        auto& props = root->PlanProps;
        auto& graph = props.StageGraph;
        const auto& source = graph.AddStage();
        const auto& sink = graph.AddStage();
        left->Props.StageId = source.Id();
        right->Props.StageId = join->Props.StageId = sink.Id();
        const auto& edge = graph.Connect(source, sink, MakeIntrusive<TMapConnection>(graph.AllocateOutput(source)));
        props.BindStageInput(*join, 0, edge);
        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const auto&, auto) { return true; });
        log.StartPlan(0);
        log.RecordReuse(edge.Id(), std::array<ui32, 1>{a});
        auto state = log.BuildState(props.InfoUnitRegistry);
        const auto plan = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        UNIT_ASSERT(std::any_of(plan.fields.begin(), plan.fields.end(), [](const auto& field) {
            return field.key == "LeftExchange" && field.value.starts_with("Map · reuse ");
        }));
        log.StartPlan(1);
        UNIT_ASSERT(!log.Partitioning(edge.Id()));
    }

    Y_UNIT_TEST(ExchangeDecisionsIncludeParallelismSpillingAndFinalHash) {
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b");
        auto left = f.Read({a}), right = f.Read({b});
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Inner", TJoinIUs{{a, b}});
        auto root = f.Root(join, {});
        auto& props = root->PlanProps;
        auto& graph = props.StageGraph;
        const auto& source = graph.AddStage();
        const auto& sink = graph.AddStage();
        left->Props.StageId = right->Props.StageId = source.Id();
        join->Props.StageId = sink.Id();
        const auto& parallel = graph.Connect(source, sink,
            MakeIntrusive<TUnionAllConnection>(graph.AllocateOutput(source), true));
        props.BindStageInput(*join, 0, parallel);
        auto& shuffle = graph.Connect(source, sink,
            MakeIntrusive<TShuffleConnection>(TOrderedIUs<>{}, graph.AllocateOutput(source), true));
        props.BindStageInput(*join, 1, shuffle);
        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const auto&, auto) { return true; });
        auto exchange = [&](const char* key, bool note = false) {
            auto state = log.BuildState(root->PlanProps.InfoUnitRegistry);
            const auto plan = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
            for (const auto& field : plan.fields) {
                if (field.key == key) return note ? field.note : field.value;
            }
            return std::string{};
        };
        const auto leftBefore = exchange("LeftExchange");
        const auto rightBefore = exchange("RightExchange");
        UNIT_ASSERT_VALUES_EQUAL(leftBefore, "UnionAll · output 0 · parallel");
        UNIT_ASSERT_VALUES_EQUAL(rightBefore, "HashShuffle · output 1 · spill");
        UNIT_ASSERT(exchange("RightHash").empty());
        shuffle.SetShuffleHashFunction(NYql::NDq::EHashShuffleFuncType::HashV2);
        log.RecordHashChoice(shuffle.Id(), false);
        UNIT_ASSERT_VALUES_EQUAL(exchange("RightHash", true), "Default shuffle hash");
        log.RecordHashChoice(shuffle.Id(), true);
        UNIT_ASSERT_VALUES_EQUAL(exchange("RightHash", true), "Matches ColumnShard partitioning");
        UNIT_ASSERT_VALUES_EQUAL(exchange("RightHash"), "HashV2");
        shuffle.SetShuffleHashFunction(NYql::NDq::EHashShuffleFuncType::HashV1);
        UNIT_ASSERT_VALUES_EQUAL(exchange("RightHash"), "HashV1");
        UNIT_ASSERT(exchange("LeftHash").empty());
        UNIT_ASSERT_VALUES_EQUAL(exchange("RightExchange"), rightBefore);
        UNIT_ASSERT_VALUES_EQUAL(exchange("LeftExchange"), leftBefore);
    }

    Y_UNIT_TEST(JoinMetadataPreservesBothShuffleRequestsAndTheirKeyOrder) {
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b"), c = f.Id("c"), d = f.Id("d");
        auto join = MakeIntrusive<TOpJoin>(f.Read({a, b}), f.Read({c, d}), f.Pos, "Inner", TJoinIUs{{a, c}, {b, d}});
        auto root = f.Root(join, {});
        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const auto&, auto) { return true; });
        const auto snapshot = [&] {
            auto state = log.BuildState(root->PlanProps.InfoUnitRegistry);
            return BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        };
        const auto absent = snapshot();
        UNIT_ASSERT(std::none_of(absent.fields.begin(), absent.fields.end(), [](const auto& field) {
            return field.key == "LeftShuffleBy" || field.key == "RightShuffleBy";
        }));

        join->LeftShuffleBy = TOrderedIUs<>{b, a};
        join->RightShuffleBy = TOrderedIUs<>{d, c};
        auto state = log.BuildState(root->PlanProps.InfoUnitRegistry);
        const auto plan = BuildPlanNodeFromRoot(*root, f.ExprCtx, 0, state);
        const auto meta = MakeHtmlTraceMetadata("Trace");
        const auto check = [&](const char* key, const char* label, TInfoUnitId first, TInfoUnitId second) {
            UNIT_ASSERT(std::any_of(meta.fieldDefinitions.begin(), meta.fieldDefinitions.end(), [&](const auto& field) {
                return field.key == key && field.label == label;
            }));
            const auto it = std::find_if(plan.fields.begin(), plan.fields.end(), [&](const auto& field) { return field.key == key; });
            UNIT_ASSERT(it != plan.fields.end());
            UNIT_ASSERT_VALUES_EQUAL(it->members.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(it->members[0], state.BindName(first).Slot);
            UNIT_ASSERT_VALUES_EQUAL(it->members[1], state.BindName(second).Slot);
        };
        check("LeftShuffleBy", "Shuffle left by", b, a);
        check("RightShuffleBy", "Shuffle right by", d, c);

        join->RightShuffleBy = TOrderedIUs<>{};
        const auto reuse = snapshot();
        UNIT_ASSERT(std::any_of(reuse.fields.begin(), reuse.fields.end(), [](const auto& field) {
            return field.key == "RightShuffleBy" && field.value == "reuse partitioning";
        }));
    }

    Y_UNIT_TEST(RequestedShuffleLinksOnlyTheCurrentJoinInputs) {
        using namespace optimizer_trace;
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b"), c = f.Id("c");
        auto left = MakeIntrusive<TOpJoin>(f.Read({a}), f.Read({c}), f.Pos, "Inner", TJoinIUs{{a, c}});
        left->LeftShuffleBy = TOrderedIUs<>{a};
        auto right = f.Read({b});
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Full", TJoinIUs{{a, b}});
        join->LeftShuffleBy = TOrderedIUs<>{};
        join->RightShuffleBy = TOrderedIUs<>{b};

        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const std::string&, Tile) { return true; });
        TRuleTraceAttempt attempt(f.RboCtx, "CBO");
        auto& tile = *log.CurrentRuleTile();
        TVector<TCBOLeaf> leaves{{left, {}, "l", "l"}, {right, {}, "r", "r"}};
        const auto run = AddCboRunTrace(f.RboCtx, leaves, {}, {}, nullptr);
        run->Result = join;
        auto state = log.BuildState(f.Props.InfoUnitRegistry);
        state.OperatorTargets[left.Get()] = {Target::subtree("a")};
        state.OperatorTargets[right.Get()] = {Target::subtree("b")};
        state.OperatorTargets[join.Get()] = {Target::subtree("j")};
        log.ApplyPostBuildEnrichers(tile, state);

        const auto& tab = tile.info.value().tabs.back();
        UNIT_ASSERT_VALUES_EQUAL(tab.title, "Shuffles");
        const auto& graph = std::get<GraphWidget>(tab.widgets.at(0).body).graph;
        UNIT_ASSERT_VALUES_EQUAL(graph.nodes.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(graph.edges.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(graph.edges[0].label, "Reuse partitioning");
        UNIT_ASSERT_VALUES_EQUAL(graph.edges[0].primaryTarget->nodeId, "a");
        UNIT_ASSERT_VALUES_EQUAL(graph.edges[1].label, "Shuffle " + ToStdString(FormatInfoUnit(b, state)));
        UNIT_ASSERT_VALUES_EQUAL(graph.edges[1].primaryTarget->nodeId, "b");
        UNIT_ASSERT_VALUES_EQUAL(graph.edges[1].targets.at(1).nodeId, "j");
    }

    Y_UNIT_TEST(RepeatedTableNamesResolveToTheRightInput) {
        using namespace optimizer_trace;
        NTests::TIdTestContext f;
        const auto a = f.Id("a"), b = f.Id("b");
        const auto left = f.Read({a}), right = f.Read({b});
        // The real CBO pipeline computes input metadata before collecting
        // shufflings and sort orders. Both reads here start unordered.
        left->Props.Metadata.emplace();
        right->Props.Metadata.emplace();
        TVector<TCBOLeaf> leaves{
            {left, {}, "date_dim", "date_dim"},
            {right, {}, "date_dim1", "date_dim"}
        };
        TVector<std::shared_ptr<TRelOptimizerNode>> rels;
        for (const auto& leaf : leaves) {
            rels.push_back(std::make_shared<NOpt::TRBORelOptimizerNode>(
                TVector<TString>{leaf.RelationName}, TOptimizerStatistics{}, leaf.Op));
        }
        auto tree = std::make_shared<TJoinOptimizerNode>(
            rels[0], rels[1],
            TVector<TJoinColumn>{MakeCBOColumn("date_dim", a)},
            TVector<TJoinColumn>{MakeCBOColumn("date_dim1", b)},
            EJoinKind::InnerJoin, EJoinAlgoType::Undefined, false, false);
        const auto shuffle = BuildShuffleEliminationContext(tree, rels, leaves);
        auto& log = f.RboCtx.TraceLog;
        log.Configure([](const std::string&, Tile) { return true; });
        TRuleTraceAttempt attempt(f.RboCtx, "CBO");
        auto& tile = *log.CurrentRuleTile();
        const auto run = AddCboRunTrace(f.RboCtx, leaves, {}, {}, shuffle.FSM);
        UNIT_ASSERT(run);
        run->Search.Capture(MakeJoinHypergraph<std::bitset<64>>(tree, {}, false), "DPHypShuffleElimination", 100);
        run->Search.Outcome = TJoinSearchTrace::EOutcome::Completed;
        run->RuntimeNs = 200;

        auto state = log.BuildState(f.Props.InfoUnitRegistry);
        state.OperatorTargets[left.Get()] = {Target::node("first")};
        state.OperatorTargets[right.Get()] = {Target::node("second")};
        log.ApplyPostBuildEnrichers(tile, state);

        const auto& tabs = tile.info.value().tabs;
        UNIT_ASSERT_VALUES_EQUAL(tabs.size(), 3);
        const auto& tab = tabs.at(0);
        UNIT_ASSERT_VALUES_EQUAL(tab.widgets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tabs.at(1).title, "Search");
        UNIT_ASSERT_VALUES_EQUAL(tabs.at(2).title, "Shuffles");
        UNIT_ASSERT_VALUES_EQUAL(tab.title, "Joins");
        UNIT_ASSERT_VALUES_EQUAL(tab.targets.size(), 2);
        const auto& hypergraph = std::get<HypergraphWidget>(tab.widgets.at(0).body);
        UNIT_ASSERT_VALUES_EQUAL(hypergraph.edges.front().left.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(hypergraph.edges.front().right.size(), 1);
        UNIT_ASSERT_UNEQUAL(hypergraph.edges.front().left.front(), hypergraph.edges.front().right.front());
        UNIT_ASSERT_VALUES_EQUAL(hypergraph.edges.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(hypergraph.edges.front().targets.size(), 2);
        UNIT_ASSERT_STRING_CONTAINS(hypergraph.edges.front().text, " = ");
        UNIT_ASSERT_VALUES_EQUAL(hypergraph.nodes.size(), 2);
        for (const auto& node : hypergraph.nodes) {
            UNIT_ASSERT_VALUES_EQUAL(node.targets.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(node.primaryTarget.value().nodeId,
                node.title == "date_dim" ? "first" : "second");
        }
        const auto& fsm = std::get<SwitcherWidget>(tabs.at(2).widgets.at(0).body);
        const auto& nfsm = std::get<GraphWidget>(fsm.additionalOptions.at(0).widgets.at(0).body).graph;
        bool seenAlias = false;
        for (const auto& node : nfsm.nodes) {
            if (node.text.find("date_dim1") != std::string::npos) {
                UNIT_ASSERT_STRING_CONTAINS(node.title, ToStdString(FormatInfoUnit(b, state)));
                UNIT_ASSERT_VALUES_EQUAL(node.targets.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(node.primaryTarget.value().nodeId, "second");
                seenAlias = true;
            }
        }
        UNIT_ASSERT(seenAlias);
        UNIT_ASSERT(!nfsm.edges.empty());
        for (const auto& edge : nfsm.edges) {
            UNIT_ASSERT(edge.label.find("date_dim") == std::string::npos);
            if (edge.label.find(" = ") != std::string::npos) {
                UNIT_ASSERT_STRING_CONTAINS(edge.label, ToStdString(FormatInfoUnit(b, state)));
                UNIT_ASSERT_VALUES_EQUAL(edge.targets.size(), 2);
            }
        }
        const auto& dfsm = std::get<GraphWidget>(fsm.firstOption.widgets.at(0).body).graph;
        for (const auto& node : dfsm.nodes) {
            UNIT_ASSERT(node.text.find("Node{") == std::string::npos);
        }
        UNIT_ASSERT(std::any_of(dfsm.nodes.begin(), dfsm.nodes.end(),
            [](const GraphNode& node) { return !node.targets.empty(); }));

        const auto& settings = std::get<TableWidget>(tabs.at(1).widgets.at(0).body);
        const THashMap<std::string, std::string> rows(settings.rows.begin(), settings.rows.end());
        UNIT_ASSERT_VALUES_EQUAL(rows.at("Algorithm"), run->Search.Algorithm);
        UNIT_ASSERT_VALUES_EQUAL(rows.at("Outcome"), "Completed");
        UNIT_ASSERT(!rows.contains("Hard timeout"));
        UNIT_ASSERT_UNEQUAL(rows.at("Predicted"), rows.at("Elapsed"));
    }
}

} // namespace NKikimr::NKqp
