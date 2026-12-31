#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_opt.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_snapshot.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_transformer.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_workload_helpers.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service_id.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <algorithm>
#include <array>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NKikimr::NKqp::NYqlTests;

namespace {

constexpr std::array<ui32, 3> BenchmarkQueryCount{22, 99, 43};

// The new RBO continues every plan from its own pre-CBO snapshot.
const TString RoundTripPragma = "PRAGMA ydb.OptRboSnapshotRoundTrip = \"true\";\n";

struct TExplained {
    TString Plan;
    TString Ast;
};

NYql::TExprNode::TPtr ParsePhysicalAst(const TString& text, NYql::TExprContext& ctx, const TString& label) {
    auto ast = NYql::ParseAst(text);
    UNIT_ASSERT_C(ast.IsOk(), label << " could not be parsed: " << ast.Issues.ToString());
    NYql::TExprNode::TPtr root;
    UNIT_ASSERT_C(NYql::CompileExpr(*ast.Root, root, ctx, nullptr, nullptr),
        label << " could not be compiled: " << ctx.IssueManager.GetIssues().ToString());

    // Number distinct stages by their first occurrence so output references still identify their producer.
    using NYql::NDq::TDqStageSettings;
    using NYql::NNodes::TDqStageBase;
    ui32 stageNumber = 0;
    NYql::VisitExpr(root, [&](const NYql::TExprNode::TPtr& node) {
        if (TDqStageBase::Match(node.Get())) {
            const auto stageId = ToString(++stageNumber);
            auto& settings = node->ChildRef(TDqStageBase::idx_Settings);
            auto items = settings->ChildrenList();
            for (auto& item : items) {
                const auto name = item->Head().Content();
                if (name == TDqStageSettings::LogicalIdSettingName || name == TDqStageSettings::IdSettingName) {
                    const auto& id = item->Tail();
                    item = ctx.ChangeChild(*item, 1, ctx.NewAtom(id.Pos(), stageId, id.Flags()));
                }
            }
            settings = ctx.ChangeChildren(*settings, std::move(items));
        }
        return true;
    });
    return root;
}

void NormalizePlanStageGuids(NJson::TJsonValue& value, THashMap<TString, ui32>& stageIds) {
    if (value.IsMap()) {
        auto& fields = value.GetMapSafe();
        TVector<TString> keys;
        keys.reserve(fields.size());
        for (const auto& [key, _] : fields) {
            keys.push_back(key);
        }
        std::sort(keys.begin(), keys.end());
        for (const auto& key : keys) {
            auto& child = fields.at(key);
            if (key == "StageGuid" && child.IsString()) {
                child = ToString(stageIds.emplace(child.GetStringSafe(), stageIds.size()).first->second);
            } else {
                NormalizePlanStageGuids(child, stageIds);
            }
        }
    } else if (value.IsArray()) {
        for (auto& child : value.GetArraySafe()) {
            NormalizePlanStageGuids(child, stageIds);
        }
    }
}

NJson::TJsonValue ParsePhysicalPlan(const TString& text, const TString& label) {
    NJson::TJsonValue plan;
    UNIT_ASSERT_C(NJson::ReadJsonTree(text, &plan), label << " is invalid JSON: " << text);
    THashMap<TString, ui32> stageIds;
    NormalizePlanStageGuids(plan, stageIds);
    return plan;
}

std::optional<TExplained> Explain(TKikimrRunner& kikimr, const TString& query, TString& issues) {
    auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
    auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
    issues = result.GetIssues().ToString();
    if (!result.IsSuccess()) {
        return std::nullopt;
    }
    UNIT_ASSERT_C(result.GetStats() && result.GetStats()->GetPlan() && result.GetStats()->GetAst(), "Explain without a plan");
    return TExplained{TString(*result.GetStats()->GetPlan()), TString(*result.GetStats()->GetAst())};
}

// A query the new RBO compiles must compile to the same physical query through its snapshot.
// Returns false if the query does not compile at all.
bool AssertRoundTrips(TKikimrRunner& kikimr, const TString& name, const TString& query, bool expectMarkJoin = false) {
    TString issues;
    const auto explained = Explain(kikimr, query, issues);
    if (!explained) {
        Cerr << "Baseline compilation failed for " << name << ": " << issues << Endl;
        return false;
    }

    const auto restored = Explain(kikimr, RoundTripPragma + query, issues);
    UNIT_ASSERT_C(restored, name << " fails after a snapshot round trip: " << issues);
    NYql::TExprContext expectedCtx;
    NYql::TExprContext restoredCtx;
    const auto expectedAst = ParsePhysicalAst(explained->Ast, expectedCtx, name + " baseline AST");
    const auto restoredAst = ParsePhysicalAst(restored->Ast, restoredCtx, name + " restored AST");
    if (expectMarkJoin) {
        using NYql::NNodes::TDqBlockHashJoinCore;
        UNIT_ASSERT_C(NYql::FindNode(restoredAst, [](const NYql::TExprNode::TPtr& node) {
            return TDqBlockHashJoinCore::Match(node.Get()) && TDqBlockHashJoinCore(node).JoinKind().Value() == "Mark";
        }), name << " restored without a mark join");
    }
    const NYql::TExprNode* expectedNode = expectedAst.Get();
    const NYql::TExprNode* restoredNode = restoredAst.Get();
    UNIT_ASSERT_C(NYql::CompareExprTrees(expectedNode, restoredNode), name << " has different physical ASTs"
        << "\nBaseline: " << expectedNode->Dump() << "\nRestored: " << restoredNode->Dump());
    const auto expectedPlan = ParsePhysicalPlan(explained->Plan, name + " baseline plan");
    const auto restoredPlan = ParsePhysicalPlan(restored->Plan, name + " restored plan");
    UNIT_ASSERT_VALUES_EQUAL_C(restoredPlan, expectedPlan, name);
    return true;
}

NKikimrConfig::TAppConfig MakeAppConfig(bool serviceSpilling = false) {
    NKikimrConfig::TAppConfig appConfig;
    auto& config = *appConfig.MutableTableServiceConfig();
    config.SetEnableNewRBO(true);
    config.SetEnableNewRboPreCboSnapshot(true);
    config.SetEnableFallbackToYqlOptimizer(false);
    config.SetEnableFallbackOnDML(false);
    config.SetEnableFallbackOnRowTables(false);
    config.SetEnableInlineJoinFiltersAfterCBO(false);
    config.SetEnableFallbackOnMultipleStatements(false);
    config.SetAllowOlapDataQuery(true);
    config.SetDefaultLangVer(NYql::GetMaxLangVersion());
    config.SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    config.SetEnableQueryServiceSpilling(serviceSpilling);
    return appConfig;
}

void AssertBenchmarkRoundTrips(EBenchType type, bool columnStore) {
    TKikimrRunner kikimr(TKikimrSettings(MakeAppConfig()).SetWithSampleTables(false));
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    CreateTablesFromPath(session, BenchmarkSchemaPathPrefix[type], BenchmarkSchemaPath[type], columnStore);

    // Same prelude as the benchmark workload tests.
    const TString prelude = R"(
        $to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
        $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
        $round = ($x,$y) -> {return $x;};
    )";

    ui32 compiled = 0;
    for (ui32 id = 1; id <= BenchmarkQueryCount[type]; ++id) {
        const auto query = prelude + ReadBenchmarkQuery(type, id);
        compiled += AssertRoundTrips(kikimr, TStringBuilder() << "Query " << id, query);
    }
    UNIT_ASSERT_C(compiled > 0, "No benchmark query compiled");
}

// Shapes the benchmarks do not cover: effects, subqueries, grouping sets, windows,
// parameters, index lookups and shared subqueries.
void AssertQueriesRoundTrip(bool spilling) {
    NKikimrKqp::TKqpSetting spillingSetting;
    spillingSetting.SetName("_KqpEnableSpilling");
    spillingSetting.SetValue(spilling ? "true" : "false");
    TKikimrRunner kikimr(TKikimrSettings(MakeAppConfig(spilling)).SetKqpSettings({spillingSetting}).SetWithSampleTables(false));

    auto client = kikimr.GetQueryClient();
    auto created = client.ExecuteQuery(R"(
        CREATE TABLE `/Root/t1` (a Int64 NOT NULL, b String, c Int64, PRIMARY KEY (a), INDEX idx_c GLOBAL ON (c));
        CREATE TABLE `/Root/t2` (a Int64 NOT NULL, b String, c Int64, PRIMARY KEY (a));
        CREATE TABLE `/Root/t3` (a Int64 NOT NULL, b String, c Int64, PRIMARY KEY (a)) WITH (STORE = COLUMN);
    )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

    struct TQueryCase {
        TString Name;
        TString Query;
        bool ExpectMarkJoin = false;
    };
    const TVector<TQueryCase> queries = {
        {"zero limit", R"(
            SELECT b AS payload, a AS id FROM `/Root/t1` ORDER BY c LIMIT 0 OFFSET 2;
        )"},
        {"shared empty subquery", R"(
            $empty = (SELECT a, b FROM `/Root/t1` LIMIT 0);
            SELECT a FROM $empty UNION ALL SELECT a FROM $empty;
        )"},
        {"nested zero limits", R"(
            SELECT a FROM (SELECT a FROM `/Root/t1` LIMIT 0) LIMIT 0;
        )"},
        {"join order limit", R"(
            SELECT t1.a, t2.b FROM `/Root/t1` AS t1 JOIN `/Root/t2` AS t2 ON t1.a = t2.a
            WHERE t1.c > 10 ORDER BY t1.a LIMIT 5 OFFSET 2;
        )"},
        {"group by having", R"(
            SELECT c, COUNT(*) AS cnt, SUM(a) AS s FROM `/Root/t1` GROUP BY c HAVING COUNT(*) > 1;
        )"},
        {"in and exists", R"(
            SELECT a FROM `/Root/t1` AS t1
            WHERE a IN (SELECT c FROM `/Root/t2`) AND EXISTS (SELECT 1 FROM `/Root/t3` AS t3 WHERE t3.a = t1.a);
        )"},
        {"correlated IN mark join", R"(
            SELECT l.c IN (SELECT r.c FROM `/Root/t2` AS r WHERE r.b = l.b) AS m
            FROM `/Root/t1` AS l;
        )", true},
        {"correlated EXISTS mark join", R"(
            SELECT EXISTS (SELECT r.a FROM `/Root/t2` AS r WHERE r.b = l.b AND r.a > l.a) AS m
            FROM `/Root/t1` AS l;
        )", true},
        {"scalar subquery", R"(
            SELECT a, (SELECT MAX(c) FROM `/Root/t2` AS t2 WHERE t2.a = t1.a) AS m FROM `/Root/t1` AS t1;
        )"},
        {"union all", R"(
            SELECT a, b FROM `/Root/t1` UNION ALL SELECT a, b FROM `/Root/t2`;
        )"},
        {"window", R"(
            SELECT a, SUM(c) OVER (PARTITION BY b ORDER BY a) AS s FROM `/Root/t1`;
        )"},
        {"rollup", R"(
            SELECT b, c, COUNT(*) AS cnt FROM `/Root/t1` GROUP BY ROLLUP(b, c);
        )"},
        {"distinct", R"(
            SELECT DISTINCT b FROM `/Root/t1`;
        )"},
        {"index lookup", R"(
            SELECT a, b FROM `/Root/t1` WHERE c = 5;
        )"},
        {"key range", R"(
            SELECT b FROM `/Root/t1` WHERE a BETWEEN 3 AND 7;
        )"},
        {"parameter", R"(
            DECLARE $p AS Int64;
            SELECT a FROM `/Root/t1` WHERE a = $p;
        )"},
        {"column store aggregate", R"(
            SELECT b, COUNT(DISTINCT c) AS d FROM `/Root/t3` GROUP BY b;
        )"},
        {"column store filter", R"(
            SELECT a FROM `/Root/t3` WHERE b LIKE '%x%' AND c > 3;
        )"},
        {"shared subquery", R"(
            $shared = (SELECT c, COUNT(*) AS n FROM `/Root/t1` GROUP BY c);
            SELECT l.c, l.n + r.n AS n FROM $shared AS l JOIN $shared AS r ON l.c = r.c;
        )"},
        {"upsert select", R"(
            UPSERT INTO `/Root/t2` SELECT a, b, c FROM `/Root/t1` WHERE c > 100;
        )"},
        {"insert values", R"(
            INSERT INTO `/Root/t2` (a, b, c) VALUES (1000, 'z', 1);
        )"},
        {"update", R"(
            UPDATE `/Root/t2` SET b = 'x' WHERE a = 1;
        )"},
        {"delete", R"(
            DELETE FROM `/Root/t2` WHERE a > 5;
        )"},
    };

    for (const auto& [name, query, expectMarkJoin] : queries) {
        UNIT_ASSERT_C(AssertRoundTrips(kikimr, name, "PRAGMA YqlSelect = 'force';\n" + query, expectMarkJoin),
            "Baseline compilation failed for " << name);
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpRboSnapshot) {
    Y_UNIT_TEST(MinMaxBy) {
        auto config = MakeAppConfig();
        config.MutableTableServiceConfig()->SetEnableNewYqlParser(true);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto created = session.ExecuteSchemeQuery(
            "CREATE TABLE t (id Int64 NOT NULL, g Int64 NOT NULL, v String, PRIMARY KEY (id));").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        UNIT_ASSERT(AssertRoundTrips(kikimr, "MIN_BY and MAX_BY",
            "SELECT g, MIN_BY(v, id), MAX_BY(id, v), COUNT(DISTINCT v) FROM t GROUP BY g;"));
    }

    Y_UNIT_TEST(CaptureVisitsSharedSubplanInputOnce) {
        struct TCountingSource : TOpEmptySource {
            using TOpEmptySource::TOpEmptySource;

            const TUnorderedIUs& GetUniqueRawInputIUs() const override {
                ++Visits;
                return TOpEmptySource::GetUniqueRawInputIUs();
            }

            mutable ui32 Visits = 0;
        };
        NYql::TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        auto source = MakeIntrusive<TCountingSource>(pos);
        auto root = MakeIntrusive<TOpRoot>(source, pos, TOrderedIUs<TString>{});
        auto& props = root->PlanProps;
        // One binding points to the main input. Another points to a detached map sharing that input.
        const auto sourceBinding = props.InfoUnitRegistry.AddGenerated();
        const auto mapBinding = props.InfoUnitRegistry.AddGenerated();
        props.Subplans.Add(sourceBinding, source, ESubplanType::EXISTS);
        props.Subplans.Add(mapBinding, MakeIntrusive<TOpMap>(source, pos, TMapIUs{}), ESubplanType::EXISTS);

        const auto snapshot = SerializePlanRoot(*root, ctx);
        UNIT_ASSERT_VALUES_EQUAL(source->Visits, 1);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.OperatorsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.SubplansSize(), 2);
        const auto sourceIndex = snapshot.GetInput();
        UNIT_ASSERT(snapshot.GetOperators(sourceIndex).HasEmptySource());
        const auto& sourceEntry = snapshot.GetSubplans(0);
        const auto& mapEntry = snapshot.GetSubplans(1);
        UNIT_ASSERT_VALUES_EQUAL(sourceEntry.GetBinding(), sourceBinding);
        UNIT_ASSERT_VALUES_EQUAL(sourceEntry.GetPlan(), sourceIndex);
        UNIT_ASSERT_VALUES_EQUAL(mapEntry.GetBinding(), mapBinding);
        const auto& map = snapshot.GetOperators(mapEntry.GetPlan());
        UNIT_ASSERT(map.HasMap());
        UNIT_ASSERT_VALUES_EQUAL(map.InputsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(map.GetInputs(0), sourceIndex);
    }

    Y_UNIT_TEST(CaptureSharedArgumentType) {
        NYql::TExprContext ctx;
        const auto pos = ctx.AppendPosition(NYql::TPosition(4, 8, "query.sql"));
        constexpr ui32 depth = 30;
        const NYql::TTypeAnnotationNode* type = ctx.MakeType<NYql::TUnitExprType>();
        NYql::ExpandType(pos, *type, ctx);
        const auto cachedTypes = ctx.TypeAsNodeCache;
        for (ui32 i = 0; i < depth; ++i) {
            type = ctx.MakeType<NYql::TTupleExprType>(NYql::TTypeAnnotationNode::TListType{type, type});
        }
        auto arg = ctx.NewArgument(pos, "row");
        arg->SetTypeAnn(type);
        auto identity = ctx.NewLambda(pos, {ctx.NewArguments(pos, {arg}), arg});
        identity->SetTypeAnn(type);
        auto source = MakeIntrusive<TOpEmptySource>(pos, identity);
        auto root = MakeIntrusive<TOpRoot>(source, pos, TOrderedIUs<TString>{});
        const auto snapshot = SerializePlanRoot(*root, ctx);
        UNIT_ASSERT(ctx.TypeAsNodeCache == cachedTypes);
        const auto expressions = NYql::DeserializeGraph(pos, snapshot.GetExpressions(), ctx);
        const auto lambdaId = snapshot.GetOperators(0).GetEmptySource().GetInput();
        const auto typeId = snapshot.GetExpressionEntries(lambdaId).GetArgTypes(0);
        auto node = expressions->ChildPtr(typeId);
        UNIT_ASSERT(node->Pos() == pos);
        for (ui32 i = 0; i < depth; ++i) {
            UNIT_ASSERT(node->IsCallable("TupleType") && node->ChildrenSize() == 2);
            UNIT_ASSERT(node->Child(0) == node->Child(1));
            node = node->ChildPtr(0);
        }
        UNIT_ASSERT(node->IsCallable("UnitType"));
    }

    Y_UNIT_TEST(RestoreSkipsRewriteSelect) {
        TKikimrRunner kikimr(TKikimrSettings(MakeAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto statistics = runtime.AllocateEdgeActor();
        runtime.RegisterService(NStat::MakeStatServiceID(runtime.GetNodeId()), statistics);
        NYql::TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        auto root = MakeIntrusive<TOpRoot>(MakeIntrusive<TOpEmptySource>(pos), pos, TOrderedIUs<TString>{});
        root->PlanProps.ResultIndex = 0;
        NKikimrKqpRbo::TPreCboSnapshot snapshot;
        *snapshot.AddRoots() = SerializePlanRoot(*root, ctx);

        auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        auto config = MakeIntrusive<NYql::TKikimrConfiguration>();
        config->FeatureFlags.SetEnableColumnStatistics(true);
        config->SetEnableNewRBOPhysicalStagePeephole(false);
        auto queryCtx = MakeIntrusive<NYql::TKikimrQueryContext>(registry.Get(), CreateDefaultTimeProvider(), CreateDefaultRandomProvider());
        queryCtx->Type = NYql::EKikimrQueryType::Query;
        auto tables = MakeIntrusive<NYql::TKikimrTablesData>();
        auto optimizeCtx = MakeIntrusive<NOpt::TKqpOptimizeContext>("cluster", config, queryCtx, tables, nullptr);
        auto transformCtx = MakeIntrusive<TKqlTransformContext>(config, queryCtx, tables);
        // The empty plan cannot produce this request by inspecting its operators.
        const TString statTable = "/Root/stats";
        auto* columns = snapshot.MutableColumnStatistics()->AddSimpleColumn();
        columns->SetTable(statTable);
        columns->AddColumns("value");
        auto& desc = tables->GetOrAddTable("cluster", "/Root", statTable);
        desc.Metadata = MakeIntrusive<NYql::TKikimrTableMetadata>("cluster", statTable);
        desc.Metadata->DoesExist = true;
        desc.Metadata->Kind = NYql::EKikimrTableKind::Datashard;
        desc.Metadata->PathId = NYql::TKikimrPathId(123, 456);
        desc.Metadata->Columns["value"].Id = 7;

        NYql::TTypeAnnotationContext typeCtx;
        auto coreAnnotator = NYql::CreateExtCallableTypeAnnotationTransformer(typeCtx);
        auto dqAnnotator = NYql::NDq::CreateDqTypeAnnotationTransformer();
        auto kqpAnnotator = NOpt::CreateKqpTypeAnnotationTransformer("cluster", tables, config);
        const auto annotate = [&](const NYql::TExprNode::TPtr& input, NYql::TExprNode::TPtr& output, NYql::TExprContext& exprCtx) {
            if (kqpAnnotator->CanParse(*input)) {
                return kqpAnnotator->Transform(input, output, exprCtx);
            }
            if (dqAnnotator->CanParse(*input)) {
                return dqAnnotator->Transform(input, output, exprCtx);
            }
            return coreAnnotator->Transform(input, output, exprCtx);
        };
        auto annotator = NYql::CreateTypeAnnotationTransformer(
            TAutoPtr<NYql::IGraphTransformer>(NYql::CreateFunctorTransformer(annotate).Release()), typeCtx);
        auto transformer = CreateKqpNewRBOTransformer(optimizeCtx, typeCtx, std::move(annotator),
            *tables, "cluster", "/Root", runtime.GetActorSystem(0), *registry, transformCtx);
        auto rewriteSelect = CreateKqpRewriteSelectTransformer(optimizeCtx, typeCtx, *transformer);

        // Deserializing a truncated graph reports an error. Fallback must preserve the open scope.
        auto malformed = snapshot;
        malformed.MutableRoots(0)->MutableExpressions()->pop_back();
        optimizeCtx->PreCboSnapshot = malformed.SerializeAsString();
        {
            NYql::TIssueScopeGuard guard(ctx.IssueManager, [] { return MakeIntrusive<NYql::TIssue>("host scope"); });
            ctx.IssueManager.RaiseIssue(NYql::TIssue("before restore"));
            auto emptyQueryList = ctx.NewList(pos, {});
            NYql::TExprNode::TPtr fallback;
            UNIT_ASSERT(rewriteSelect->Transform(emptyQueryList, fallback, ctx) == NYql::IGraphTransformer::TStatus::Ok);
            ctx.IssueManager.RaiseIssue(NYql::TIssue("after fallback"));
        }
        const auto issues = ctx.IssueManager.GetCompletedIssues();
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetMessage(), "host scope");
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetSubIssues().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetSubIssues().front()->GetMessage(), "before restore");
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetSubIssues().back()->GetMessage(), "after fallback");
        ctx.IssueManager.Reset();
        rewriteSelect->Rewind();
        transformer->Rewind();

        // Only the saved statistics request mentions the missing table. A cache miss
        // must compile the input without dispatching even the valid part of the request.
        auto stale = snapshot;
        auto* missing = stale.MutableColumnStatistics()->AddEqHeightHistogram();
        missing->SetTable("/Root/dropped");
        auto* tuple = missing->AddTuples();
        tuple->AddValues("a");
        tuple->AddValues("b");
        optimizeCtx->PreCboSnapshot = stale.SerializeAsString();
        auto empty = ctx.NewList(pos, {});
        auto source = ctx.NewCallable(pos, "KqpOpEmptySource", {});
        auto result = ctx.NewList(pos, {ctx.NewCallable(pos, "KqpOpRoot", {source, empty}), empty});
        auto query = ctx.NewList(pos, {ctx.NewList(pos, {result}), empty});
        auto queryList = ctx.NewList(pos, {query});
        NYql::TExprNode::TPtr fallbackInput, fallbackPlan;
        UNIT_ASSERT(rewriteSelect->Transform(queryList, fallbackInput, ctx) == NYql::IGraphTransformer::TStatus::Ok);
        UNIT_ASSERT_C(transformer->Transform(fallbackInput, fallbackPlan, ctx) == NYql::IGraphTransformer::TStatus::Ok,
            ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(fallbackPlan && NYql::NNodes::TKqpPhysicalQuery::Match(fallbackPlan.Get()));
        UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());

        transformCtx->Reset();
        rewriteSelect->Rewind();
        transformer->Rewind();
        optimizeCtx->PreCboSnapshot = snapshot.SerializeAsString();

        // RewriteSelect expects a KqlQueryList. A valid snapshot needs only a source position here.
        auto input = ctx.NewAtom(pos, "snapshot");
        NYql::TExprNode::TPtr rewritten;
        UNIT_ASSERT_C(rewriteSelect->Transform(input, rewritten, ctx) == NYql::IGraphTransformer::TStatus::Ok,
            ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(rewritten == input);
        NYql::TExprNode::TPtr output;
        UNIT_ASSERT(transformer->Transform(rewritten, output, ctx) == NYql::IGraphTransformer::TStatus::Async);
        auto future = transformer->GetAsyncFuture(*rewritten);
        auto request = runtime.GrabEdgeEventRethrow<NStat::TEvStatistics::TEvGetStatistics>(statistics);
        UNIT_ASSERT(request->Get()->StatType == NStat::EStatType::SIMPLE_COLUMN);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->StatRequests.size(), 1);
        const auto& item = request->Get()->StatRequests.front();
        UNIT_ASSERT(item.PathId == TPathId(123, 456));
        UNIT_ASSERT(item.ColumnTags.AsSingle() == 7);
        auto reply = NActors::MakeEventUnique<NStat::TEvStatistics::TEvGetStatisticsResult>();
        auto& stat = reply->StatResponses.emplace_back();
        stat.Req = item;
        stat.SimpleColumn.Data.emplace().SetCountDistinct(23);
        runtime.Send(IEventHandle::Create(request->Sender, statistics, reply.release()));
        runtime.WaitFor("snapshot statistics response", [&] { return future.IsReady(); });
        const auto status = transformer->ApplyAsyncChanges(rewritten, output, ctx);
        UNIT_ASSERT(typeCtx.ColumnStatisticsByTableName.at(statTable)->Data.at("value").HyperLogLog == 23);
        UNIT_ASSERT_C(status == NYql::IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(output && NYql::NNodes::TKqpPhysicalQuery::Match(output.Get()));
    }

    Y_UNIT_TEST(RestoreChecksUntypedIndexTable) {
        NYql::TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const TString path = "/Root/Table/by_value/indexImplTable";
        const NYql::TKikimrPathId savedId(1, 42);
        auto table = ctx.NewCallable(pos, NYql::NNodes::TKqpTable::CallableName(), {
            ctx.NewAtom(pos, path), ctx.NewAtom(pos, savedId.ToString()), ctx.NewAtom(pos, ""), ctx.NewAtom(pos, "7")});
        auto read = MakeIntrusive<TOpRead>("t", TUnorderedIUs{}, NYql::EStorageType::RowStorage, table,
            nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, TPhysicalOpProps{}, pos);
        auto root = MakeIntrusive<TOpRoot>(read, pos, TOrderedIUs<TString>{});
        const auto snapshot = SerializePlanRoot(*root, ctx);

        auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        auto tables = MakeIntrusive<NYql::TKikimrTablesData>();
        auto config = MakeIntrusive<NYql::TKikimrConfiguration>();
        auto query = MakeIntrusive<NYql::TKikimrQueryContext>(registry.Get(), CreateDefaultTimeProvider(), CreateDefaultRandomProvider());
        NOpt::TKqpOptimizeContext optimizeCtx("cluster", config, query, tables, nullptr);
        NYql::TTypeAnnotationContext types;
        NYql::TNullTransformer annotator;
        TRBOContext rboCtx(optimizeCtx, ctx, types, annotator, *registry);

        UNIT_ASSERT(!TryRestorePlanRoot(snapshot, rboCtx));
        auto& desc = tables->GetOrAddTable("cluster", "/Root", path);
        desc.Metadata = MakeIntrusive<NYql::TKikimrTableMetadata>("cluster", path);
        desc.Metadata->DoesExist = true;
        desc.Metadata->PathId = savedId;
        desc.Metadata->SchemaVersion = 7;
        UNIT_ASSERT(TryRestorePlanRoot(snapshot, rboCtx));
        desc.Metadata->PathId = NYql::TKikimrPathId(1, 43);
        UNIT_ASSERT(!TryRestorePlanRoot(snapshot, rboCtx));
        desc.Metadata->PathId = savedId;
        ++desc.Metadata->SchemaVersion;
        UNIT_ASSERT(!TryRestorePlanRoot(snapshot, rboCtx));
        UNIT_ASSERT(ctx.IssueManager.GetIssues().Empty());
    }

    Y_UNIT_TEST_TWIN(CompileResponseSnapshotFlag, SnapshotEnabled) {
        auto appConfig = MakeAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableNewRboPreCboSnapshot(SnapshotEnabled);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false).SetUseRealThreads(false));
        const auto created = kikimr.RunCall([&] {
            return kikimr.GetQueryClient().ExecuteQuery(
                "CREATE TABLE `/Root/snapshot_input` (id Int64 NOT NULL, value Int64, "
                "PRIMARY KEY (id), INDEX by_value GLOBAL ON (value));",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const TString query = "SELECT id, value FROM `/Root/snapshot_input` ORDER BY value LIMIT 2;";
        bool receivedPreparedQuery = false;
        bool usedNewRbo = false;
        std::optional<TString> snapshotBytes;
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto compileService = runtime.GetLocalServiceId(MakeKqpCompileServiceID(runtime.GetNodeId()));
        const auto observer = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](TEvKqp::TEvCompileResponse::TPtr& ev) {
            const auto& response = *ev->Get();
            const auto& result = *response.CompileResult;
            if (ev->Recipient == compileService && result.Query && result.Query->Text() == query) {
                receivedPreparedQuery = bool(result.PreparedQuery);
                usedNewRbo = result.UsedNewRbo;
                if (response.CacheOutput.PreCboGraph) {
                    snapshotBytes = response.CacheOutput.PreCboGraph->Serialized;
                }
            }
        });

        TString issues;
        const auto explained = kikimr.RunCall([&] { return Explain(kikimr, query, issues); });
        UNIT_ASSERT_C(explained, issues);
        UNIT_ASSERT_STRING_CONTAINS(explained->Ast, "/Root/snapshot_input/by_value/indexImplTable");
        UNIT_ASSERT_C(receivedPreparedQuery, "The compile actor did not return a prepared query to the compile service");
        UNIT_ASSERT(usedNewRbo);
        UNIT_ASSERT_VALUES_EQUAL(snapshotBytes.has_value(), SnapshotEnabled);
        if (snapshotBytes) {
            NKikimrKqpRbo::TPreCboSnapshot snapshot;
            UNIT_ASSERT(snapshot.ParseFromString(*snapshotBytes));
            UNIT_ASSERT_VALUES_EQUAL(snapshot.RootsSize(), 1);
            const auto& root = snapshot.GetRoots(0);
            NYql::TExprContext ctx;
            const auto expressions = NYql::DeserializeGraph(ctx.AppendPosition({}), root.GetExpressions(), ctx);
            ui32 reads = 0;
            for (const auto& op : root.GetOperators()) {
                if (op.HasRead()) {
                    ++reads;
                    const NYql::NNodes::TKqpTable table(expressions->ChildPtr(op.GetRead().GetTableCallable()));
                    UNIT_ASSERT_VALUES_EQUAL(table.Path().Value(), "/Root/snapshot_input");
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(reads, 1);
        }
    }

    Y_UNIT_TEST_TWIN(TPCH, ColumnStore) {
        AssertBenchmarkRoundTrips(EBenchType::TPCH, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS, ColumnStore) {
        AssertBenchmarkRoundTrips(EBenchType::TPCDS, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(ClickBench, ColumnStore) {
        AssertBenchmarkRoundTrips(EBenchType::CLICKBENCH, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(Queries, Spilling) {
        AssertQueriesRoundTrip(Spilling);
    }
}

} // namespace NKikimr::NKqp
