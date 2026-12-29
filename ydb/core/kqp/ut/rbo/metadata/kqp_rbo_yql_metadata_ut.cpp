#include <ydb/core/kqp/ut/olap/helpers/get_value.h>
#include <ydb/core/kqp/ut/olap/helpers/query_executor.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>
#include <ydb/core/kqp/ut/olap/helpers/test_case.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/query_id.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/settings.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>
#include <ydb/core/kqp/opt/rbo/kqp_plan_conversion_utils.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_cbo.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <ydb/core/kqp/opt/rbo/rules/kqp_cbo_trees.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_test_helpers.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace_output.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/aclib/aclib.h>
#include <yql/essentials/core/pg_settings/guc_settings.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>
#include <yql/essentials/parser/pg_wrapper/interface/codec.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <ydb/public/lib/ut_helpers/ut_helpers_query.h>
#include <ydb/public/lib/ydb_cli/common/format.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/string/split.h>

#include <algorithm>
#include <array>
#include <ctime>
#include <optional>
#include <regex>
#include <fstream>
#include <utility>

// These headers import NKikimr::NKqp into the global namespace, so include them last
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_aggregation_builder.h>
#include <ydb/core/kqp/opt/rbo/physical_conversion/kqp_rbo_physical_join_builder.h>

#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_plan_helpers.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_workload_helpers.h>

namespace NKikimr::NKqp {
namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;
using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYql::NNodes;
using namespace NStat;
using namespace NKikimr::NKqp::NYqlTests;

void AssertLogicalCardinality(ELogicalCardinality actual, ELogicalCardinality expected) {
    UNIT_ASSERT_VALUES_EQUAL(ui32(actual), ui32(expected));
}

void EliminateZeroLimits(TOpRoot& root, TRBOContext& ctx) {
    TVector<std::unique_ptr<IRule>> rules;
    rules.emplace_back(std::make_unique<TEliminateZeroLimitRule>());
    TRuleBasedStage("Eliminate zero limits", std::move(rules)).RunStage(root, ctx);
}

size_t CountOperatorInTraversal(TOpRoot& root, const IOperator* expected) {
    size_t count = 0;
    for (const auto& item : root) {
        count += item.Current == expected;
    }
    return count;
}

TString LoadTPCHYqlQuery(ui32 queryId) {
    const TString toDecimal = R"($to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };)";
    const TString toDecimalMax = R"($to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };)";
    return toDecimal + "\n" + toDecimalMax + "\n"
        + ReadBenchmarkQuery(EBenchType::TPCH, queryId);
}

} // namespace

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYqlTests;

Y_UNIT_TEST_SUITE(KqpRboYql) {

    Y_UNIT_TEST(OperatorIteratorMovePreservesDeepTraversal) {
        const TPositionHandle pos;
        TIntrusivePtr<IOperator> op = MakeIntrusive<TOpEmptySource>(pos);
        for (size_t i = 0; i < 30; ++i) {
            op = MakeIntrusive<TOpJoin>(std::move(op), MakeIntrusive<TOpEmptySource>(pos), pos, "Cross", TPairedIUs{});
        }
        auto* expected = op.get();
        TOpRoot root(std::move(op), pos, {});
        auto source = root.begin();
        TOpIterator moved(std::move(source));
        UNIT_ASSERT(source == TOpEnd{});
        ++source;
        UNIT_ASSERT(source == TOpEnd{});
        auto assigned = root.begin();
        assigned = std::move(moved);
        UNIT_ASSERT(moved == TOpEnd{});
        ++moved;
        UNIT_ASSERT(moved == TOpEnd{});
        size_t count = 0;
        IOperator* last = nullptr;
        for (; assigned != TOpEnd{}; ++assigned) {
            last = assigned->Current;
            ++count;
        }
        UNIT_ASSERT_VALUES_EQUAL(count, 61);
        UNIT_ASSERT_VALUES_EQUAL(last, expected);
    }

    Y_UNIT_TEST(MapUniqueRawInputIUsFollowExpressionMutations) {
        NTests::TIdTestContext f;
        const auto first = f.Id(), replacement = f.Id(), output = f.Id(), duplicate = f.Id(), again = f.Id();
        auto map = f.Copies(MakeIntrusive<TOpEmptySource>(f.Pos), {{output, first}, {duplicate, first}});
        UNIT_ASSERT(map->GetUniqueRawInputIUs() == TUnorderedIUs{first});
        map->SetMapElementExpression(output, f.Column(replacement));
        UNIT_ASSERT(map->GetUniqueRawInputIUs() == (TUnorderedIUs{first, replacement}));
        map->RemoveMapElement(duplicate);
        UNIT_ASSERT(map->GetUniqueRawInputIUs() == TUnorderedIUs{replacement});
        map->AddMapElement(again, TMapElement(f.Column(first)));
        UNIT_ASSERT(map->GetUniqueRawInputIUs() == (TUnorderedIUs{first, replacement}));
        TMapIUs definitions;
        definitions.Add(again, f.Column(first));
        map->SetMapElements(std::move(definitions));
        UNIT_ASSERT(map->GetUniqueRawInputIUs() == TUnorderedIUs{first});
    }

    Y_UNIT_TEST(MapElementClassifiesOnlyExactCopies) {
        NTests::TIdTestContext f;
        const auto source = f.Id();
        const TMapElement copy(f.Column(source));
        const TMapElement calculation(f.Constant());
        const TMapElement conversion(MakeUnaryCallable("Just", f.Column(source)));
        UNIT_ASSERT(copy.IsColumnAccess());
        UNIT_ASSERT_VALUES_EQUAL(copy.GetColumnAccess(), source);
        UNIT_ASSERT(!calculation.IsColumnAccess());
        UNIT_ASSERT(!conversion.IsColumnAccess());
    }

    Y_UNIT_TEST(SubplanRegistryMutationInvariants) {
        NTests::TIdTestContext f;
        const auto binding = f.Id(), dependency = f.Id(), local = f.Id(), secondLocal = f.Id(), missing = f.Id();
        auto& subplans = f.Props.Subplans;
        UNIT_ASSERT_EXCEPTION_CONTAINS(subplans.Add(binding, {}, ESubplanType::EXISTS), yexception, "null subplan");
        subplans.Add(binding, MakeIntrusive<TOpEmptySource>(f.Pos), ESubplanType::EXISTS);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            subplans.Add(binding, MakeIntrusive<TOpEmptySource>(f.Pos), ESubplanType::EXISTS),
            yexception, "Duplicate subplan binding");
        TDependencyIUs captures;
        const auto* type = f.ExprCtx.MakeType<TDataExprType>(EDataSlot::Uint64);
        captures.Add(local, TCapturedIU{dependency, type});
        captures.Add(secondLocal, TCapturedIU{dependency, type});
        subplans.ReplacePlan(binding, MakeIntrusive<TOpAddDependencies>(
            MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, std::move(captures)));
        subplans.RefreshDependencies(binding);
        UNIT_ASSERT(subplans.At(binding).DependentIUs == TUnorderedIUs{dependency});
        UNIT_ASSERT_EXCEPTION_CONTAINS(subplans.ReplacePlan(binding, {}), yexception, "null subplan");
        UNIT_ASSERT_EXCEPTION_CONTAINS(subplans.Remove(missing), yexception, "Unknown subplan binding");
    }

    Y_UNIT_TEST(SubplanBindingsCannotBeRenamed) {
        NTests::TIdTestContext f;
        const auto binding = f.Id(), replacement = f.Id();
        auto& subplans = f.Props.Subplans;
        subplans.Add(binding, MakeIntrusive<TOpEmptySource>(f.Pos), ESubplanType::EXISTS);
        UNIT_ASSERT_EXCEPTION_CONTAINS(subplans.RenameExternalReferences({{binding, replacement}}),
            yexception, "cannot be rebound as parameters");
        UNIT_ASSERT_EXCEPTION_CONTAINS(subplans.RenameExternalReferences({{replacement, binding}}),
            yexception, "cannot be rebound as parameters");
    }

    Y_UNIT_TEST(ExpressionInputIUsFollowSubplanRegistryMutations) {
        NTests::TIdTestContext f;
        const auto binding = f.Id(), dependency = f.Id(), local = f.Id();
        auto expression = f.Column(binding);
        UNIT_ASSERT(expression.GetRawInputIUs() == TUnorderedIUs{binding});
        UNIT_ASSERT(expression.GetInputIUs(false, true) == TUnorderedIUs{binding});
        f.Props.Subplans.Add(binding, MakeIntrusive<TOpEmptySource>(f.Pos), ESubplanType::EXISTS);
        UNIT_ASSERT(expression.GetInputIUs(false, true).Empty());
        TDependencyIUs captures;
        captures.Add(local, TCapturedIU{dependency, f.ExprCtx.MakeType<TDataExprType>(EDataSlot::Uint64)});
        f.Props.Subplans.ReplacePlan(binding, MakeIntrusive<TOpAddDependencies>(
            MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, std::move(captures)));
        f.Props.Subplans.RefreshDependencies(binding);
        UNIT_ASSERT(expression.GetInputIUs(false, true) == TUnorderedIUs{dependency});
        f.Props.Subplans.Remove(binding);
        UNIT_ASSERT(expression.GetInputIUs(false, true) == TUnorderedIUs{binding});
    }

    Y_UNIT_TEST(ExpressionInputIUBufferSupportsAllResolutionModes) {
        NTests::TIdTestContext f;
        const auto binding = f.Id(), tuple = f.Id(), dependency = f.Id(), local = f.Id();
        auto expression = f.Column(binding);
        TDependencyIUs captures;
        captures.Add(local, TCapturedIU{dependency, f.ExprCtx.MakeType<TDataExprType>(EDataSlot::Uint64)});
        f.Props.Subplans.Add(binding, MakeIntrusive<TOpAddDependencies>(
            MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, std::move(captures)), ESubplanType::IN_SUBPLAN, {tuple}, local);
        f.Props.Subplans.RefreshDependencies(binding);
        UNIT_ASSERT(expression.GetInputIUs(false, false).Empty());
        UNIT_ASSERT(expression.GetInputIUs(true, false) == TUnorderedIUs{binding});
        UNIT_ASSERT(expression.GetInputIUs(false, true) == (TUnorderedIUs{tuple, dependency}));
        UNIT_ASSERT(expression.GetInputIUs(true, true) == (TUnorderedIUs{binding, tuple, dependency}));
        UNIT_ASSERT(expression.GetInputIUs(false, false).Empty());
    }

    Y_UNIT_TEST(SubplanTraversalFollowsRegistryMutations) {
        NTests::TIdTestContext f;
        const auto binding = f.Id(), replacement = f.Id();
        auto filter = MakeIntrusive<TOpFilter>(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, f.Column(binding));
        auto* consumer = filter.get();
        filter->SetFilterExpression(f.Column(replacement));
        UNIT_ASSERT(filter->GetUniqueRawInputIUs() == TUnorderedIUs{replacement});
        filter->SetFilterExpression(f.Column(binding));
        auto root = f.Root(std::move(filter), {});
        auto& subplans = root->PlanProps.Subplans;
        UNIT_ASSERT(consumer->GetSubplanIUs(subplans).Empty());
        auto original = MakeIntrusive<TOpEmptySource>(f.Pos);
        auto substitute = MakeIntrusive<TOpEmptySource>(f.Pos);
        auto* originalPtr = original.get();
        auto* substitutePtr = substitute.get();
        subplans.Add(binding, std::move(original), ESubplanType::EXISTS);
        UNIT_ASSERT(consumer->GetSubplanIUs(subplans) == TUnorderedIUs{binding});
        UNIT_ASSERT_VALUES_EQUAL(CountOperatorInTraversal(*root, originalPtr), 1);
        subplans.ReplacePlan(binding, std::move(substitute));
        UNIT_ASSERT_VALUES_EQUAL(CountOperatorInTraversal(*root, originalPtr), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountOperatorInTraversal(*root, substitutePtr), 1);
        subplans.Remove(binding);
        UNIT_ASSERT(consumer->GetSubplanIUs(subplans).Empty());
        UNIT_ASSERT_VALUES_EQUAL(CountOperatorInTraversal(*root, substitutePtr), 0);
    }

    Y_UNIT_TEST(SubplanTraversalResumesRawIUResolutionAfterMove) {
        NTests::TIdTestContext f;
        const auto first = f.Id(), second = f.Id();
        auto firstPlan = MakeIntrusive<TOpEmptySource>(f.Pos);
        auto secondPlan = MakeIntrusive<TOpEmptySource>(f.Pos);
        auto* firstPtr = firstPlan.get();
        auto* secondPtr = secondPlan.get();
        f.Props.Subplans.Add(first, std::move(firstPlan), ESubplanType::EXISTS);
        f.Props.Subplans.Add(second, std::move(secondPlan), ESubplanType::EXISTS);
        auto root = f.Root(MakeIntrusive<TOpFilter>(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos,
            MakeBinaryPredicate("And", f.Column(first), f.Column(second))), {});
        auto iterator = root->begin();
        UNIT_ASSERT(iterator->Current == firstPtr);
        UNIT_ASSERT(iterator->SubplanIU && *iterator->SubplanIU == first);
        TOpIterator moved(std::move(iterator));
        UNIT_ASSERT(iterator == TOpEnd{});
        ++moved;
        UNIT_ASSERT(moved != TOpEnd{});
        UNIT_ASSERT(moved->Current == secondPtr);
        UNIT_ASSERT(moved->SubplanIU && *moved->SubplanIU == second);
    }

    Y_UNIT_TEST(ComputeParentsHandlesSharedDagAndIgnoresInactiveSubplans) {
        NTests::TIdTestContext f;
        auto hub = TReplicate::Create(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, f.Props.InfoUnitRegistry);
        auto left = hub->AddOutput(), right = hub->AddOutput();
        auto* leftPtr = left.get();
        auto* rightPtr = right.get();
        auto join = MakeIntrusive<TOpJoin>(std::move(left), std::move(right), f.Pos, "Cross", TPairedIUs{});
        auto* joinPtr = join.get();
        auto inactiveChild = MakeIntrusive<TOpEmptySource>(f.Pos);
        auto* inactivePtr = inactiveChild.get();
        f.Props.Subplans.Add(f.Id(), MakeIntrusive<TOpJoin>(std::move(inactiveChild),
            MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, "Cross", TPairedIUs{}), ESubplanType::EXISTS);
        auto root = f.Root(std::move(join), {});
        root->ComputeParents();
        UNIT_ASSERT_VALUES_EQUAL(joinPtr->Parents.size(), 1);
        UNIT_ASSERT(joinPtr->Parents[0].first == root.get());
        UNIT_ASSERT_VALUES_EQUAL(hub->GetOutputs().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(hub->GetInput()->Parents.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(leftPtr->Parents[0].first, joinPtr);
        UNIT_ASSERT_VALUES_EQUAL(leftPtr->Parents[0].second, 0);
        UNIT_ASSERT_VALUES_EQUAL(rightPtr->Parents[0].first, joinPtr);
        UNIT_ASSERT_VALUES_EQUAL(rightPtr->Parents[0].second, 1);
        UNIT_ASSERT(inactivePtr->Parents.empty());
        UNIT_ASSERT(&leftPtr->GetChild(0) == &rightPtr->GetChild(0));
        size_t visits = 0;
        for (const auto& item : *root) {
            visits += item.Current == hub->GetInput().Get();
        }
        UNIT_ASSERT_VALUES_EQUAL(visits, 1);
        auto replacement = MakeIntrusive<TOpEmptySource>(f.Pos);
        leftPtr->SetChild(0, replacement);
        UNIT_ASSERT(rightPtr->GetChild(0) == replacement);
        UNIT_ASSERT(hub->GetInput() == replacement);
        root->ComputeParents();
        UNIT_ASSERT_VALUES_EQUAL(replacement->Parents.size(), 2);
    }

    Y_UNIT_TEST(ProjectedKqpOpMapPreservesAvailableInputIds) {
        NTests::TIdTestContext f;
        auto& ctx = f.ExprCtx;
        const auto empty = ctx.NewCallable(f.Pos, "KqpOpEmptySource", {});
        auto constant = f.Constant().Node;
        constant->TailPtr()->SetTypeAnn(ctx.MakeType<TDataExprType>(EDataSlot::Uint64));
        const auto first = ctx.NewCallable(f.Pos, "KqpOpMap", {empty, ctx.NewList(f.Pos, {
            ctx.NewCallable(f.Pos, "KqpOpMapElementLambda", {empty, ctx.NewAtom(f.Pos, "payload"), constant, ctx.NewAtom(f.Pos, "false")}),
            ctx.NewCallable(f.Pos, "KqpOpMapElementLambda", {empty, ctx.NewAtom(f.Pos, "unmentioned"), constant, ctx.NewAtom(f.Pos, "false")})
        })});
        auto project = [&](TExprNode::TPtr input, TStringBuf from, TStringBuf to) {
            return ctx.NewCallable(f.Pos, "KqpOpMap", {input, ctx.NewList(f.Pos, {
                ctx.NewCallable(f.Pos, "KqpOpMapElementRename", {input, ctx.NewAtom(f.Pos, to), ctx.NewAtom(f.Pos, from)})
            }), ctx.NewAtom(f.Pos, "true")});
        };
        PlanConverter converter(f.TypeCtx, ctx);
        auto plan = converter.ExprNodeToOperator(project(project(first, "payload", "projected"), "projected", "out"));
        auto& outer = CastOperator<TOpMap>(*plan);
        auto& inner = CastOperator<TOpMap>(*outer.GetInput());
        auto& initial = CastOperator<TOpMap>(*inner.GetInput());
        UNIT_ASSERT_VALUES_EQUAL(initial.GetOutputIUs().Size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(inner.GetOutputIUs().Size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(outer.GetOutputIUs().Size(), 4);
        UNIT_ASSERT(initial.GetOutputIUs().IsSubsetOf(outer.GetOutputIUs()));
        const auto outerId = *outer.GetMapElements().Keys().begin();
        const auto innerId = *inner.GetMapElements().Keys().begin();
        UNIT_ASSERT_VALUES_EQUAL(outer.GetMapElements().Find(outerId)->GetColumnAccess(), innerId);
        UNIT_ASSERT_VALUES_EQUAL(converter.PlanProps.InfoUnitRegistry.Get(outerId).GetFullName(), "out");
    }

    Y_UNIT_TEST(ReplaceAliasSubqueryDoesNotDuplicateVisibleColumns) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();

        auto schemeResult = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/test` (
                D Utf8 NOT NULL,
                S Utf8 NOT NULL,
                V Utf8,
                PRIMARY KEY(D, S)
            ) WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(R"(
            PRAGMA YqlSelect = 'force';

            SELECT t1.S AS result
            FROM (
                SELECT D, S, V
                FROM `/Root/test`
            ) AS t1
            WHERE t1.D = 'd'
            ORDER BY result;
        )",
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
            .ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    Y_UNIT_TEST(DistinctAllTypeMatchesLogicalOutputColumns) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();

        auto schemeResult = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/dups` (
                id Int64 NOT NULL,
                k Int64 NOT NULL,
                v Int64 NOT NULL,
                PRIMARY KEY(id)
            ) WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct()
            .AddMember("id").Int64(1)
            .AddMember("k").Int64(10)
            .AddMember("v").Int64(100)
            .EndStruct();
        rows.AddListItem().BeginStruct()
            .AddMember("id").Int64(2)
            .AddMember("k").Int64(10)
            .AddMember("v").Int64(100)
            .EndStruct();
        rows.AddListItem().BeginStruct()
            .AddMember("id").Int64(3)
            .AddMember("k").Int64(10)
            .AddMember("v").Int64(101)
            .EndStruct();
        rows.AddListItem().BeginStruct()
            .AddMember("id").Int64(4)
            .AddMember("k").Int64(20)
            .AddMember("v").Int64(200)
            .EndStruct();
        rows.EndList();

        auto upsertResult = tableClient.BulkUpsert("/Root/dups", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(R"(
            PRAGMA YqlSelect = 'force';

            SELECT d.k
            FROM (
                SELECT DISTINCT k, v
                FROM `/Root/dups`
            ) AS d
            ORDER BY d.k;
        )",
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings())
            .ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[10];[10];[20]])");
    }

    Y_UNIT_TEST(TPCH_YQL_CBO4_ColumnLineageMapping) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);

        auto settings = NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false);
        settings.SetKqpSettings({MakeTPCHStatsSetting()});
        TKikimrRunner kikimr(settings);

        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
        CreateTablesFromPath(tableSession, BenchmarkSchemaPathPrefix[EBenchType::TPCH], BenchmarkSchemaPath[EBenchType::TPCH], /*useColumnStore*/ true);

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        for (const ui32 queryId : {2, 3, 10}) {
            auto result = querySession.ExecuteQuery(LoadTPCHYqlQuery(queryId),
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
            ).ExtractValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), "Expected TPCH q" << queryId << " explain to succeed: " << result.GetIssues().ToString());
        }
    }

    

    Y_UNIT_TEST(MapAliasCleanupSemanticRenameAndDeadSortKey) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
        CreateTablesFromPath(tableSession, BenchmarkSchemaPathPrefix[EBenchType::TPCH], BenchmarkSchemaPath[EBenchType::TPCH], /*useColumnStore*/ true);

        const TString query = R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA AnsiImplicitCrossJoin;

            $cte = (
                SELECT a1.id2 AS id2, a1.join_id AS join_id
                FROM (
                    SELECT c.c_custkey AS id2, c.c_nationkey AS join_id
                    FROM `/Root/customer` AS c
                ) AS a1
            );

            $joined = (
                SELECT X1.id2 AS left_id, X2.id2 AS right_id, X1.id2 + X2.id2 AS sort_key
                FROM
                   (
                       SELECT cte.id2 AS id2
                       FROM `/Root/supplier` AS supplier, $cte AS cte
                       WHERE supplier.s_nationkey == cte.join_id
                   ) AS X1,
                   (
                       SELECT cte.id2 AS id2
                       FROM `/Root/nation` AS nation, $cte AS cte
                       WHERE nation.n_nationkey == cte.join_id
                   ) AS X2
            );

            SELECT left_id, right_id
            FROM $joined
            ORDER BY sort_key
            LIMIT 10;
        )";

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(query,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
        ).ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats()->GetPlan().has_value(), "Missing explain plan");

        const auto plan = TString{*result.GetStats()->GetPlan()};
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "Name", "TopSort") || FindOperatorByStringField(simplifiedPlan, "Name", "Sort"), plan);
        UNIT_ASSERT_C(plan.Contains("Join"), plan);
    }

    Y_UNIT_TEST(MapMetadataAliasFanout) {
        NTests::TIdTestContext f;
        const auto id = f.Id("id"), payload = f.Id("payload"), alias = f.Id("id_alias");
        auto read = f.Read({id, payload});
        read->Props.Metadata.emplace();
        read->Props.Metadata->KeyColumns = {id};
        read->Props.Metadata->ShuffledByColumns = TOrderedIUs<>{id};
        auto map = f.Copies(std::move(read), {{alias, id}});
        map->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(map->Props.Metadata);
        UNIT_ASSERT(map->Props.Metadata->KeyColumns == TOrderedIUs<>{id});
        UNIT_ASSERT(map->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{id});
    }

    Y_UNIT_TEST(ReadShuffleMetadata) {
        NTests::TIdTestContext f;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->PartitionedByColumns = {"b", "a"};
        const auto a = f.Id("a"), b = f.Id("b");
        const auto check = [&](EKikimrTableKind kind, NYql::EStorageType storage, TUnorderedIUs columns,
                               std::optional<TOrderedIUs<>> expected) {
            table.Metadata->Kind = kind;
            auto read = f.Read(std::move(columns));
            read->StorageType = storage;
            read->Props.StageId = f.Props.StageGraph.AddSourceStage(storage).Id();
            f.Props.ColumnLineage.Clear();
            read->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(read->Props.Metadata->ShuffledByColumns == expected);
        };
        check(EKikimrTableKind::Datashard, NYql::EStorageType::RowStorage, {a, b}, std::nullopt);
        check(EKikimrTableKind::Olap, NYql::EStorageType::ColumnStorage, {a, b}, TOrderedIUs<>{b, a});
        check(EKikimrTableKind::Olap, NYql::EStorageType::ColumnStorage, {a}, std::nullopt);
        table.Metadata->PartitionedByColumns.clear();
        check(EKikimrTableKind::Olap, NYql::EStorageType::ColumnStorage, {a}, TOrderedIUs<>{});
    }

    Y_UNIT_TEST(MapAndStreamLookupPreserveInputShuffle) {
        NTests::TIdTestContext f;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->KeyColumnNames = {"key"};
        const auto key = f.Id("key"), other = f.Id("other");
        auto input = f.Read({key, other});
        input->Props.Metadata.emplace();
        auto filter = MakeIntrusive<TOpFilter>(input, f.Pos, f.Constant());
        auto lookup = MakeIntrusive<TOpTableLookup>(filter, f.Pos, input->TableCallable,
            TUnorderedIUs{}, TOpTableLookup::TLookupKeys{{key, "key"}}, "Inner", std::nullopt);
        auto& graph = f.Props.StageGraph;
        const auto& producer = graph.AddStage();
        const auto& middle = graph.AddStage();
        const auto& consumer = graph.AddStage();
        input->Props.StageId = producer.Id();
        filter->Props.StageId = middle.Id();
        lookup->Props.StageId = consumer.Id();
        f.Props.BindStageInput(*filter, 0, graph.Connect(producer, middle, MakeIntrusive<TMapConnection>(0)));
        f.Props.BindStageInput(*lookup, 0, graph.Connect(middle, consumer,
            MakeIntrusive<TStreamLookupConnection>(0, input->TableCallable, TExprNode::TPtr{})));
        const auto check = [&](std::optional<TOrderedIUs<>> shuffle) {
            input->Props.Metadata->ShuffledByColumns = shuffle;
            filter->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(filter->Props.Metadata->ShuffledByColumns == shuffle);
            lookup->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(lookup->Props.Metadata->ShuffledByColumns == shuffle);
        };
        check(std::nullopt);
        check(TOrderedIUs<>{});
        check(TOrderedIUs<>{other, key});
    }

    Y_UNIT_TEST(UnionAllShuffleDependsOnParallelConnections) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), output = f.Id();
        auto left = f.Read({a}), right = f.Read({b});
        left->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{a};
        right->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{b};
        auto op = f.Union(left, right, {{output, a, b}});
        const auto check = [&](std::optional<TOrderedIUs<>> expected) {
            op->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(op->Props.Metadata->ShuffledByColumns == expected);
        };
        f.Config->SetEnableParallelUnionAllConnectionsForExtend(false);
        check(TOrderedIUs<>{});
        f.Config->SetEnableParallelUnionAllConnectionsForExtend(true);
        check(std::nullopt);

        // Physical connections take precedence over the configuration.
        auto& graph = f.Props.StageGraph;
        const auto& lhs = graph.AddStage();
        const auto& rhs = graph.AddStage();
        const auto& consumer = graph.AddStage();
        left->Props.StageId = lhs.Id();
        right->Props.StageId = rhs.Id();
        op->Props.StageId = consumer.Id();
        auto& first = graph.Connect(lhs, consumer, MakeIntrusive<TUnionAllConnection>(0));
        auto& second = graph.Connect(rhs, consumer, MakeIntrusive<TUnionAllConnection>(0));
        f.Props.BindStageInput(*op, 0, first);
        f.Props.BindStageInput(*op, 1, second);
        check(TOrderedIUs<>{});
        second.ReplaceConnection(MakeIntrusive<TUnionAllConnection>(0, true));
        check(std::nullopt);
        first.ReplaceConnection(MakeIntrusive<TUnionAllConnection>(0, true));
        check(std::nullopt);
    }

    Y_UNIT_TEST(SharedReadGatherClearsPartitioning) {
        NTests::TIdTestContext f;
        const auto id = f.Id("id");
        auto read = f.Read({id});
        read->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{id};
        auto hub = TReplicate::Create(read, f.Pos, f.Props.InfoUnitRegistry);
        auto first = hub->AddOutput(), second = hub->AddOutput();
        first->ComputeMetadata(f.RboCtx, f.Props);
        second->ComputeMetadata(f.RboCtx, f.Props);
        const auto secondId = second->GetRebindings().At(id);

        auto map = f.Copies(first, {{f.Id(), id}});
        auto filter = MakeIntrusive<TOpFilter>(second, f.Pos, f.Constant());
        const auto check = [&](TOrderedIUs<> mapKeys, TOrderedIUs<> filterKeys) {
            map->ComputeMetadata(f.RboCtx, f.Props);
            filter->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(map->Props.Metadata->ShuffledByColumns == mapKeys);
            UNIT_ASSERT(filter->Props.Metadata->ShuffledByColumns == filterKeys);
            UNIT_ASSERT(first->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{id});
            UNIT_ASSERT(second->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{secondId});
        };
        check({id}, {secondId});

        auto& graph = f.Props.StageGraph;
        const auto& producer = graph.AddStage();
        read->Props.StageId = first->Props.StageId = second->Props.StageId = producer.Id();
        map->Props.StageId = filter->Props.StageId = producer.Id();
        check({id}, {secondId});

        const auto& consumer = graph.AddStage();
        map->Props.StageId = filter->Props.StageId = consumer.Id();
        auto& mapEdge = graph.Connect(producer, consumer, MakeIntrusive<TUnionAllConnection>(0));
        auto& filterEdge = graph.Connect(producer, consumer, MakeIntrusive<TUnionAllConnection>(1));
        f.Props.BindStageInput(*map, 0, mapEdge);
        f.Props.BindStageInput(*filter, 0, filterEdge);
        check({}, {});

        mapEdge.ReplaceConnection(MakeIntrusive<TUnionAllConnection>(0, true));
        map->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(!map->Props.Metadata->ShuffledByColumns);
        mapEdge.ReplaceConnection(MakeIntrusive<TMapConnection>(0));
        check({id}, {});
        filterEdge.ReplaceConnection(MakeIntrusive<TMapConnection>(1));
        mapEdge.ReplaceConnection(MakeIntrusive<TBroadcastConnection>(0));
        check({}, {secondId});
        filterEdge.ReplaceConnection(MakeIntrusive<TMergeConnection>(TSortIUs{{secondId, {true, true}}}, 1));
        check({}, {});
        mapEdge.ReplaceConnection(MakeIntrusive<TMaterializeConnection>(false, 0));
        map->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(!map->Props.Metadata->ShuffledByColumns);
    }

    Y_UNIT_TEST(JoinStatisticsPreserveEquivalentKeyColumns) {
        NTests::TIdTestContext f;
        const auto part = f.Id(), supp = f.Id(), id = f.Id();
        const auto linePart = f.Id(), lineSupp = f.Id();
        const auto read = [&](TUnorderedIUs columns, TOrderedIUs<> key, double rows) {
            auto input = f.Read(columns);
            auto& metadata = input->Props.Metadata.emplace();
            metadata.KeyColumns = std::move(key);
            metadata.ColumnsCount = columns.Size();
            auto& stats = input->Props.Statistics.emplace();
            stats.ERows = rows;
            stats.EBytes = rows * columns.Size() * 8;
            return input;
        };
        auto partsupp = read({part, supp}, {part, supp}, 1000);
        auto supplier = read({id}, {id}, 100);
        auto lines = read({linePart, lineSupp}, {}, 5000);
        auto joined = MakeIntrusive<TOpJoin>(partsupp, supplier, f.Pos, "Inner", TJoinIUs{{supp, id}});
        joined->ComputeMetadata(f.RboCtx, f.Props);
        joined->ComputeStatistics(f.RboCtx, f.Props);
        UNIT_ASSERT((joined->Props.Metadata->KeyColumns == TOrderedIUs<>{part, supp}));

        // The parent can use either name for the supplier component of the key.
        const auto estimate = [&](TInfoUnitId supplierKey) {
            auto parent = MakeIntrusive<TOpJoin>(lines, joined, f.Pos, "Inner",
                TJoinIUs{{linePart, part}, {lineSupp, supplierKey}});
            parent->ComputeMetadata(f.RboCtx, f.Props);
            parent->ComputeStatistics(f.RboCtx, f.Props);
            UNIT_ASSERT(parent->Props.Metadata->Type == FilteredFactTable);
            return parent->Props.Statistics->ERows;
        };
        UNIT_ASSERT_VALUES_EQUAL(estimate(supp), estimate(id));
    }

    Y_UNIT_TEST(JoinMetadataUsesBoundInputShuffle) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), x = f.Id(), y = f.Id();
        auto left = f.Read({a, b}), right = f.Read({x, y});
        left->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{a};
        right->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{x};
        auto& graph = f.Props.StageGraph;
        const auto& producer = graph.AddStage();
        const auto& consumer = graph.AddStage();
        left->Props.StageId = right->Props.StageId = producer.Id();
        // Parallel edges are bound by child index, independent of insertion order.
        const auto& rhs = graph.Connect(producer, consumer, MakeIntrusive<TShuffleConnection>(TOrderedIUs<>{y, x}, 1));
        const auto& lhs = graph.Connect(producer, consumer, MakeIntrusive<TShuffleConnection>(TOrderedIUs<>{b, a}, 0));
        const auto check = [&](const TString& kind, std::optional<TOrderedIUs<>> expected) {
            auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, kind, TJoinIUs{{a, x}, {b, y}});
            join->Props.StageId = consumer.Id();
            f.Props.BindStageInput(*join, 0, lhs);
            f.Props.BindStageInput(*join, 1, rhs);
            join->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT_C(join->Props.Metadata->ShuffledByColumns == expected, kind);
        };
        check("Left", TOrderedIUs<>{b, a});
        check("Right", TOrderedIUs<>{y, x});
        check("Full", std::nullopt);
    }

    Y_UNIT_TEST(MultipleMapConnectionsRequireMatchingShuffles) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), x = f.Id(), y = f.Id();
        auto left = f.Read({a, b}), right = f.Read({x, y});
        left->Props.Metadata.emplace();
        right->Props.Metadata.emplace();
        auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Inner", TJoinIUs{{a, x}, {b, y}});
        auto& graph = f.Props.StageGraph;
        const auto& producer = graph.AddStage();
        const auto& consumer = graph.AddStage();
        left->Props.StageId = right->Props.StageId = producer.Id();
        join->Props.StageId = consumer.Id();
        auto& rhs = graph.Connect(producer, consumer, MakeIntrusive<TMapConnection>(1));
        auto& lhs = graph.Connect(producer, consumer, MakeIntrusive<TMapConnection>(0));
        f.Props.BindStageInput(*join, 0, lhs);
        f.Props.BindStageInput(*join, 1, rhs);

        using TShuffle = std::optional<TOrderedIUs<>>;
        const auto check = [&](TShuffle l, TShuffle r, TShuffle expected) {
            left->Props.Metadata->ShuffledByColumns = l;
            right->Props.Metadata->ShuffledByColumns = r;
            join->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(join->Props.Metadata->ShuffledByColumns == expected);
            UNIT_ASSERT(left->Props.Metadata->ShuffledByColumns == l);
            UNIT_ASSERT(right->Props.Metadata->ShuffledByColumns == r);
        };
        const TOrderedIUs<> keys{a, b}, empty;
        check(keys, keys, keys);
        check(keys, TOrderedIUs<>{b, a}, std::nullopt);
        check(keys, TOrderedIUs<>{x, y}, std::nullopt);
        check(empty, empty, empty);
        check(empty, std::nullopt, std::nullopt);
        check(std::nullopt, std::nullopt, std::nullopt);

        // A broadcast does not participate in the comparison.
        rhs.ReplaceConnection(MakeIntrusive<TBroadcastConnection>(1));
        check(keys, TOrderedIUs<>{x, y}, keys);
    }

    Y_UNIT_TEST(MapConnectionsThroughSameStageOperators) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), c = f.Id(), output = f.Id();
        auto left = f.Read({a}), right = f.Read({b}), third = f.Read({c});
        left->Props.Metadata.emplace().ShuffledByColumns.emplace();
        right->Props.Metadata.emplace().ShuffledByColumns.emplace();
        third->Props.Metadata.emplace().ShuffledByColumns.emplace();
        auto filter = MakeIntrusive<TOpFilter>(left, f.Pos, f.Constant());
        TUnionAllIUs columns(TUnionInputPolicy{3});
        columns.Add(output, TUnionInputRow{{a, b, c}});
        auto op = MakeIntrusive<TOpUnionAll>(TVector<TIntrusivePtr<IOperator>>{filter, right, third},
            f.Pos, std::move(columns));
        auto& graph = f.Props.StageGraph;
        const auto& consumer = graph.AddStage();
        filter->Props.StageId = op->Props.StageId = consumer.Id();
        const auto connect = [&](IOperator& parent, ui32 index) {
            const auto& source = graph.AddStage();
            parent.GetChild(index)->Props.StageId = source.Id();
            f.Props.BindStageInput(parent, index, graph.Connect(source, consumer, MakeIntrusive<TMapConnection>(0)));
        };
        connect(*filter, 0);
        connect(*op, 1);
        connect(*op, 2);
        filter->ComputeMetadata(f.RboCtx, f.Props);
        op->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(op->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{});
        left->Props.Metadata->ShuffledByColumns.reset();
        filter->ComputeMetadata(f.RboCtx, f.Props);
        op->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(!op->Props.Metadata->ShuffledByColumns);
    }

    Y_UNIT_TEST_TWIN(DistinctMetadataFollowsStageConnection, ShuffleElimination) {
        NTests::TIdTestContext f;
        // The assigned connection determines the layout even with elimination disabled.
        f.Config->OptShuffleElimination = ShuffleElimination;
        const auto a = f.Id(), b = f.Id(), x = f.Id(), y = f.Id();
        auto read = f.Read({a, b});
        read->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{a};
        TAggregationIUs traits;
        traits.Add(x, TOpAggregationTraits{a, "distinct"});
        traits.Add(y, TOpAggregationTraits{b, "distinct"});
        auto aggregate = MakeIntrusive<TOpAggregate>(read, std::move(traits), TOrderedIUs<>{a, b}, EOpPhase::Final, true, f.Pos);
        auto& graph = f.Props.StageGraph;
        const auto& producer = graph.AddStage();
        const auto& consumer = graph.AddStage();
        read->Props.StageId = producer.Id();
        aggregate->Props.StageId = consumer.Id();
        auto& edge = graph.Connect(producer, consumer, MakeIntrusive<TShuffleConnection>(TOrderedIUs<>{b, a}, 0));
        f.Props.BindStageInput(*aggregate, 0, edge);
        const auto check = [&](TOrderedIUs<> expected) {
            f.Props.ColumnLineage.Clear();
            aggregate->ComputeMetadata(f.RboCtx, f.Props);
            UNIT_ASSERT(aggregate->Props.Metadata->ShuffledByColumns == expected);
        };
        check({y, x});
        edge.ReplaceConnection(MakeIntrusive<TMapConnection>(0));
        check({x});
        edge.ReplaceConnection(MakeIntrusive<TUnionAllConnection>(0));
        check({});
    }

    Y_UNIT_TEST(ReverseBlockJoinPreservesRequestedShuffleOrder) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), x = f.Id(), y = f.Id();
        auto relation = [&](const TString& name, TUnorderedIUs columns) {
            return std::make_shared<NOpt::TRBORelOptimizerNode>(
                TVector<TString>{name}, TOptimizerStatistics{}, f.Read(std::move(columns)));
        };
        auto plan = std::make_shared<TJoinOptimizerNode>(relation("L", {a, b}), relation("R", {x, y}),
            TVector<TJoinColumn>{MakeCBOColumn("L", a), MakeCBOColumn("L", b)},
            TVector<TJoinColumn>{MakeCBOColumn("R", x), MakeCBOColumn("R", y)},
            EJoinKind::LeftJoin, EJoinAlgoType::ReverseBlockJoin, false, false);
        plan->ShuffleLeftSideBy = plan->LeftJoinKeys;
        plan->ShuffleRightSideBy = plan->RightJoinKeys;

        // A parent join may rely on the requested order even if the scan offers the reverse.
        auto join = CastOperator<TOpJoin>(ConvertOptimizedTree(plan, {}, f.Pos, f.ExprCtx, f.Props));
        join->GetLeftInput()->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{b, a};
        join->GetRightInput()->Props.Metadata.emplace();
        const auto [left, right] = GetInputPartitioning(*join, true);
        UNIT_ASSERT((left == TOrderedIUs<>{a, b}));
        UNIT_ASSERT((right == TOrderedIUs<>{x, y}));
    }

    Y_UNIT_TEST(JoinPartitioningFromMetadata) {
        NTests::TIdTestContext f;
        f.Config->OptShuffleElimination = true;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->Kind = EKikimrTableKind::Olap;
        table.Metadata->PartitionedByColumns = {"b", "a"};

        const auto a = f.Id("a"), b = f.Id("b"), c = f.Id("c");
        const auto x = f.Id("a"), y = f.Id("b"), z = f.Id("c");
        auto join = MakeIntrusive<TOpJoin>(f.Read({a, b, c}), f.Read({x, y, z}), f.Pos, "Inner",
            TJoinIUs{{a, x}, {b, y}, {c, z}});
        auto root = f.Root(join, {});
        const auto check = [&](TOrderedIUs<> lhs, TOrderedIUs<> rhs) {
            root->ComputePlanMetadata(f.RboCtx);
            const auto [left, right] = GetInputPartitioning(*join, f.Config->GetEnableShuffleElimination());
            UNIT_ASSERT(left == lhs && right == rhs);
            UNIT_ASSERT(join->Props.Metadata->ShuffledByColumns == lhs);
        };

        // Preserve the storage order and subset, independently of predicate order.
        check({b, a}, {y, x});
        check({b, a}, {y, x});
        join->JoinKeys = TJoinIUs{{a, y}, {b, x}, {c, z}};
        check({b, a}, {x, y});
        UNIT_ASSERT(!join->Props.JoinAlgo && !join->HasShuffleRequests());

        // Empty CBO requests still have to match the current key pairs.
        join->Props.JoinAlgo = EJoinAlgoType::GraceJoin;
        join->LeftShuffleBy.emplace();
        join->RightShuffleBy.emplace();
        check({b, a}, {x, y});
        join->JoinKeys = TJoinIUs{{a, x}, {b, y}, {c, z}};
        check({b, a}, {y, x});

        // CBO can preserve one side or request a different order on both.
        join->RightShuffleBy = TOrderedIUs<>{y, x};
        check({b, a}, {y, x});
        UNIT_ASSERT(join->LeftShuffleBy->Items().empty());
        join->LeftShuffleBy = TOrderedIUs<>{a, b};
        join->RightShuffleBy = TOrderedIUs<>{x, y};
        check({a, b}, {x, y});

        // Copying physical properties onto a reordered join must not carry over the old requests.
        auto swapped = join->WithInputs(join->GetRightInput(), join->GetLeftInput(), TJoinIUs{{x, a}, {y, b}, {z, c}});
        swapped->Props = join->Props;
        UNIT_ASSERT(!swapped->HasShuffleRequests());
        swapped->ComputeMetadata(f.RboCtx, root->PlanProps);
        UNIT_ASSERT((swapped->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{y, x}));
    }

    Y_UNIT_TEST(JoinShuffleReuseAfterCastsRequiresOrderedIds) {
        auto check = [](TVector<TString> partition, bool reuse, bool useAlias = false, EDataSlot rightType = EDataSlot::Int16) {
            NTests::TIdTestContext f;
            auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
            table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
            table.Metadata->DoesExist = true;
            table.Metadata->Kind = EKikimrTableKind::Olap;
            table.Metadata->PartitionedByColumns = std::move(partition);
            const auto a = f.Id("a"), b = f.Id("b"), alias = f.Id(), x = f.Id("x"), y = f.Id("y");
            auto left = f.Copies(f.Read({a, b}), {{alias, a}});
            auto right = f.Read({x, y});
            auto join = MakeIntrusive<TOpJoin>(left, right, f.Pos, "Inner", TJoinIUs{{useAlias ? alias : a, x}, {b, y}});
            join->Props.JoinAlgo = EJoinAlgoType::GraceJoin;
            join->LeftShuffleBy.emplace();
            join->RightShuffleBy = TOrderedIUs<>{x, y};
            auto root = f.Root(join, {});
            f.SetType(*left);
            auto& ctx = f.ExprCtx;
            const auto* type = ctx.MakeType<TDataExprType>(rightType);
            const TVector<const TItemExprType*> fields = {
                ctx.MakeType<TItemExprType>(ctx.GetIndexAsString(x), type),
                ctx.MakeType<TItemExprType>(ctx.GetIndexAsString(y), type)
            };
            right->Type = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(fields));

            TMaterializeJoinKeyCastsStage().RunStage(*root, f.RboCtx);
            const auto lhs = join->LeftShuffleBy;
            const auto rhs = join->RightShuffleBy;
            UNIT_ASSERT(lhs && rhs);
            UNIT_ASSERT_VALUES_EQUAL(lhs->Items().empty(), reuse);
            root->ComputePlanMetadata(f.RboCtx);
            UNIT_ASSERT(join->LeftShuffleBy == lhs && join->RightShuffleBy == rhs);
            UNIT_ASSERT(join->Props.Metadata->ShuffledByColumns == (reuse ? left->Props.Metadata->ShuffledByColumns : lhs));
        };
        // Casting the right input preserves the left hash only on an exact match.
        check({"a", "b"}, true);
        check({"b", "a"}, false);
        check({"a"}, false);
        check({}, false);
        // Only a type-preserving path can rely on CBO's inferred alias equivalence.
        check({"a", "b"}, false, true);
        check({"a", "b"}, true, true, EDataSlot::Int32);
    }

    Y_UNIT_TEST(ShuffleReuseAcrossMixedBroadcasts) {
        NTests::TIdTestContext f;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->Kind = EKikimrTableKind::Olap;
        table.Metadata->PartitionedByColumns = {"a"};
        const auto a = f.Id("a"), b = f.Id(), c = f.Id(), d = f.Id(), e = f.Id();
        auto ab = MakeIntrusive<TOpJoin>(f.Read({a}), f.Read({b}), f.Pos, "Inner", TJoinIUs{{a, b}});
        auto abc = MakeIntrusive<TOpJoin>(ab, f.Read({c}), f.Pos, "Inner", TJoinIUs{{b, c}});
        auto join = MakeIntrusive<TOpJoin>(abc, f.Read({d}), f.Pos, "Inner", TJoinIUs{{c, d}});
        auto map = f.Copies(join, {{f.Id(), a}});
        auto parent = MakeIntrusive<TOpJoin>(map, f.Read({e}), f.Pos, "Inner", TJoinIUs{{c, e}});
        ab->Props.JoinAlgo = abc->Props.JoinAlgo = EJoinAlgoType::MapJoin;
        join->Props.JoinAlgo = parent->Props.JoinAlgo = EJoinAlgoType::GraceJoin;
        join->LeftShuffleBy.emplace();
        join->RightShuffleBy = TOrderedIUs<>{d};
        parent->LeftShuffleBy.emplace();
        parent->RightShuffleBy = TOrderedIUs<>{e};
        auto root = f.Root(parent, {});

        // Equal Double representations of a and c do not imply equal Int64 values.
        for (const auto& item : *root) {
            auto& op = *item.Current;
            TVector<const TItemExprType*> fields;
            for (auto id : op.GetOutputIUs()) {
                auto type = f.ExprCtx.MakeType<TDataExprType>(id == b ? EDataSlot::Double : EDataSlot::Int64);
                fields.push_back(f.ExprCtx.MakeType<TItemExprType>(f.ExprCtx.GetIndexAsString(id), type));
            }
            op.Type = f.ExprCtx.MakeType<TListExprType>(f.ExprCtx.MakeType<TStructExprType>(fields));
        }
        TMaterializeJoinKeyCastsStage().RunStage(*root, f.RboCtx);
        UNIT_ASSERT(join->LeftShuffleBy == TOrderedIUs<>{c});
        UNIT_ASSERT(join->RightShuffleBy == TOrderedIUs<>{d});
        // The parent can reuse the corrected hash through the intervening Map.
        UNIT_ASSERT(parent->LeftShuffleBy == TOrderedIUs<>{});
        root->ComputePlanMetadata(f.RboCtx);
        UNIT_ASSERT(abc->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{a});
        UNIT_ASSERT(parent->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{c});
    }

    Y_UNIT_TEST(LimitZeroInputTypeAnnotation) {
        NTests::TIdTestContext f;
        auto annotator = NYql::CreateTypeAnnotationTransformer(
            NYql::CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
        TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
        const auto zero = MakeConstant("Uint64", "0", f.Pos, &f.ExprCtx);
        auto limit = MakeIntrusive<TOpLimit>(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, zero, EOpPhase::Undefined);
        auto root = f.Root(limit, {});
        EliminateZeroLimits(*root, ctx);

        const auto& rows = CastOperator<TOpEmptySource>(*root->GetInput()).Input;
        UNIT_ASSERT(rows && !rows->GetTypeAnn());
        UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(rows->GetTypeAnn());
        UNIT_ASSERT(rows->Head().GetTypeAnn());
    }

    Y_UNIT_TEST(LimitZeroCardinality) {
        NTests::TIdTestContext f;
        const auto zero = MakeConstant("Uint32", "0", f.Pos, &f.ExprCtx);
        auto limit = MakeIntrusive<TOpLimit>(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, zero, EOpPhase::Undefined);
        auto root = f.Root(limit, {});
        EliminateZeroLimits(*root, f.RboCtx);

        const auto check = [&](const TIntrusivePtr<IOperator>& source, ELogicalCardinality card, double rows) {
            UNIT_ASSERT(source->Kind == EOperator::EmptySource);
            source->ComputeMetadata(f.RboCtx, root->PlanProps);
            source->ComputeStatistics(f.RboCtx, root->PlanProps);
            AssertLogicalCardinality(source->Props.Metadata->LogicalCard, card);
            UNIT_ASSERT_VALUES_EQUAL(source->Props.Statistics->ERows, rows);
            UNIT_ASSERT_VALUES_EQUAL(source->Props.Statistics->EBytes, rows);
        };
        check(root->GetInput(), ELogicalCardinality::Zero, 0);
        check(MakeIntrusive<TOpEmptySource>(f.Pos), ELogicalCardinality::One, 1);
        auto parameter = f.ExprCtx.NewCallable(f.Pos, "Parameter", {f.ExprCtx.NewAtom(f.Pos, "$rows")});
        check(MakeIntrusive<TOpEmptySource>(f.Pos, parameter), ELogicalCardinality::ZeroOrMore, 1);
    }

    Y_UNIT_TEST(LimitZeroOnPrimaryReplicateOutput) {
        NTests::TIdTestContext f;
        const auto value = f.Id("value"), output = f.Id();
        const auto* field = f.ExprCtx.MakeType<TItemExprType>("value", f.ExprCtx.MakeType<TDataExprType>(EDataSlot::Int32));
        const auto* row = f.ExprCtx.MakeType<TStructExprType>(TVector<const TItemExprType*>{field});
        auto parameter = f.ExprCtx.NewCallable(f.Pos, "Parameter", {f.ExprCtx.NewAtom(f.Pos, "$rows")});
        parameter->SetTypeAnn(f.ExprCtx.MakeType<TListExprType>(row));
        auto input = MakeIntrusive<TOpEmptySource>(f.Pos, parameter, TUnorderedIUs{value});
        auto hub = TReplicate::Create(input, f.Pos, f.Props.InfoUnitRegistry);
        auto first = hub->AddOutput(), second = hub->AddOutput();
        const auto other = second->GetRebindings().At(value);
        const auto zero = MakeConstant("Uint64", "0", f.Pos, &f.ExprCtx);
        auto limit = MakeIntrusive<TOpLimit>(first, f.Pos, zero, EOpPhase::Undefined);
        auto root = f.Root(f.Union(limit, second, {{output, value, other}}), {{output, "result"}});

        EliminateZeroLimits(*root, f.RboCtx);
        TGlobalInliningStage("Inline copies").RunStage(*root, f.RboCtx);
        NTests::AssertIdInvariants(*root, root->PlanProps);
        const auto& merge = CastOperator<TOpUnionAll>(*root->GetInput());
        UNIT_ASSERT(merge.GetInput(1) == input);
        UNIT_ASSERT_VALUES_EQUAL(merge.GetColumns().At(output).Inputs[1], value);
    }

    Y_UNIT_TEST(LimitZeroPreservesEffectfulOffset) {
        NTests::TIdTestContext f;
        const auto zero = MakeConstant("Uint64", "0", f.Pos, &f.ExprCtx);
        const auto offset = f.Constant();
        offset.GetExpressionBody()->SetSideEffects(NYql::ESideEffects::General);
        auto limit = MakeIntrusive<TOpLimit>(MakeIntrusive<TOpEmptySource>(f.Pos), f.Pos, zero, offset, EOpPhase::Undefined);
        auto root = f.Root(limit, {});
        EliminateZeroLimits(*root, f.RboCtx);
        UNIT_ASSERT(root->GetInput() == limit);
    }

    Y_UNIT_TEST(LogicalCardinalityLimits) {
        using C = ELogicalCardinality;
        struct TCase {
            C Input;
            std::optional<ui64> Limit; // nullopt represents a runtime expression
            std::optional<ui64> Offset;
            C Complete;
            C Intermediate;
        };
        const TCase cases[] = {
            {C::One, 0, 0, C::Zero, C::Zero},
            {C::One, 1, 1, C::Zero, C::Zero},
            {C::One, 2, 0, C::One, C::One},
            {C::One, std::nullopt, 0, C::ZeroOrOne, C::ZeroOrOne},
            {C::One, 1, std::nullopt, C::ZeroOrOne, C::ZeroOrOne},
            {C::Zero, std::nullopt, std::nullopt, C::Zero, C::Zero},
            {C::ZeroOrOne, 2, 1, C::Zero, C::Zero},
            {C::ZeroOrMore, 0, std::nullopt, C::Zero, C::Zero},
            {C::ZeroOrMore, 1, 0, C::ZeroOrOne, C::ZeroOrMore},
            {C::ZeroOrMore, 2, 0, C::ZeroOrMore, C::ZeroOrMore},
            {C::OneOrMore, 1, 0, C::One, C::OneOrMore},
            {C::OneOrMore, 2, 0, C::OneOrMore, C::OneOrMore},
            {C::OneOrMore, 1, 1, C::ZeroOrOne, C::ZeroOrMore},
            {C::OneOrMore, 2, std::nullopt, C::ZeroOrMore, C::ZeroOrMore},
            {C::OneOrMore, std::nullopt, 0, C::ZeroOrMore, C::ZeroOrMore},
        };
        NTests::TIdTestContext f;
        const auto parameter = f.Column(f.Id("parameter"));
        for (const auto& test : cases) {
            for (const TString type : {"Uint32", "Uint64"}) {
                const auto expression = [&](std::optional<ui64> value) {
                    return value ? MakeConstant(type, ToString(*value), f.Pos, &f.ExprCtx) : parameter;
                };
                auto input = f.Read({});
                input->Props.Metadata.emplace();
                input->Props.Metadata->LogicalCard = test.Input;
                for (const auto phase : {EOpPhase::Undefined, EOpPhase::Final, EOpPhase::Intermediate}) {
                    const auto expected = phase == EOpPhase::Intermediate ? test.Intermediate : test.Complete;
                    TOpLimit limit(input, f.Pos, expression(test.Limit), expression(test.Offset), phase);
                    limit.ComputeMetadata(f.RboCtx, f.Props);
                    AssertLogicalCardinality(limit.Props.Metadata->LogicalCard, expected);
                    if (test.Offset == std::optional<ui64>{0}) {
                        TOpLimit noOffset(input, f.Pos, expression(test.Limit), phase);
                        noOffset.ComputeMetadata(f.RboCtx, f.Props);
                        AssertLogicalCardinality(noOffset.Props.Metadata->LogicalCard, expected);
                        TOpSort top(input, f.Pos, TSortIUs{}, expression(test.Limit));
                        top.SetSortPhase(phase);
                        top.ComputeMetadata(f.RboCtx, f.Props);
                        AssertLogicalCardinality(top.Props.Metadata->LogicalCard, expected);
                    }
                }
            }
        }
        UNIT_ASSERT(f.Constant().IsLiteralOne());
        const auto maxCount = MakeConstant("Uint64", "18446744073709551615", f.Pos, &f.ExprCtx);
        UNIT_ASSERT_VALUES_EQUAL(*maxCount.GetUnsignedLiteral(), Max<ui64>());
    }

    Y_UNIT_TEST(CtasReadPropagatesMetadataWithoutTableStatistics) {
        NTests::TIdTestContext f;
        const auto key = f.Id("key");
        auto read = f.Read({key});
        read->TableCallable = NNodes::Build<NNodes::TKqpTable>(f.ExprCtx, f.Pos)
            .Path().Build("/Root/pending").PathId().Build("")
            .SysView().Build("").Version().Build("0").Done().Ptr();
        // Recomputing must discard facts from a previous pass.
        read->Props.Metadata.emplace().ShuffledByColumns = TOrderedIUs<>{key};
        read->Props.Statistics.emplace();
        read->Props.Cost = 1.0;
        auto limit = MakeIntrusive<TOpLimit>(read, f.Pos, f.Constant(), EOpPhase::Undefined);
        auto top = MakeIntrusive<TOpSort>(limit, f.Pos, TSortIUs{}, f.Constant());
        auto root = f.Root(top, {{key, "key"}});

        root->ComputePlanMetadata(f.RboCtx);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Metadata->ColumnsCount, 1);
        UNIT_ASSERT(!read->Props.Metadata->ShuffledByColumns);
        UNIT_ASSERT(limit->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{});
        UNIT_ASSERT(top->Props.Metadata->ShuffledByColumns == TOrderedIUs<>{});

        root->ComputePlanStatistics(f.RboCtx);
        UNIT_ASSERT(!top->Props.Statistics);
        UNIT_ASSERT(!top->Props.Cost);
    }

    Y_UNIT_TEST(LogicalCardinalityLimitBoundsContainConcreteResults) {
        using C = ELogicalCardinality;
        const auto contains = [](C card, ui64 rows) {
            switch (card) {
                case C::Zero: return rows == 0;
                case C::One: return rows == 1;
                case C::ZeroOrOne: return rows <= 1;
                case C::OneOrMore: return rows >= 1;
                case C::ZeroOrMore: return true;
            }
            return false;
        };
        NTests::TIdTestContext f;
        const auto parameter = f.Column(f.Id("parameter"));
        for (const auto card : {C::Zero, C::One, C::ZeroOrOne, C::OneOrMore, C::ZeroOrMore}) {
            auto input = f.Read({});
            input->Props.Metadata.emplace();
            input->Props.Metadata->LogicalCard = card;
            // -1 is unknown at compilation time. Enumerate actual runtime
            // counts independently, including two-partition intermediate limits.
            for (int count = -1; count <= 2; ++count) {
                for (int offset = -1; offset <= 2; ++offset) {
                    const auto expression = [&](int value) {
                        return value < 0 ? parameter : MakeConstant("Uint64", ToString(value), f.Pos, &f.ExprCtx);
                    };
                    for (const auto phase : {EOpPhase::Undefined, EOpPhase::Intermediate}) {
                        TOpLimit limit(input, f.Pos, expression(count), expression(offset), phase);
                        limit.ComputeMetadata(f.RboCtx, f.Props);
                        for (ui64 a = 0; a <= 4; ++a) {
                            for (ui64 b = 0; b <= 4; ++b) {
                                if (!contains(card, a + b)) {
                                    continue;
                                }
                                for (ui64 n = 0; n <= 3; ++n) {
                                    for (ui64 skip = 0; skip <= 3; ++skip) {
                                        if ((count >= 0 && n != ui64(count)) || (offset >= 0 && skip != ui64(offset))) {
                                            continue;
                                        }
                                        const auto execute = [&](ui64 rows) { return Min(rows > skip ? rows - skip : 0, n); };
                                        const auto rows = phase == EOpPhase::Intermediate ? execute(a) + execute(b) : execute(a + b);
                                        UNIT_ASSERT_C(contains(limit.Props.Metadata->LogicalCard, rows),
                                            "input=" << ui32(card) << " limit=" << count << " offset=" << offset
                                            << " partitions=" << a << "," << b << " rows=" << rows);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(LogicalCardinalityAggregationPhasesAndGroupingSets) {
        using C = ELogicalCardinality;
        NTests::TIdTestContext f;
        const auto key = f.Id("key"), value = f.Id("value");
        for (const auto card : {C::Zero, C::One, C::ZeroOrOne, C::OneOrMore, C::ZeroOrMore}) {
            auto input = f.Read({key, value});
            input->Props.Metadata.emplace();
            input->Props.Metadata->LogicalCard = card;
            for (const auto phase : {EOpPhase::Undefined, EOpPhase::Final, EOpPhase::Intermediate}) {
                TAggregationIUs scalarTraits;
                scalarTraits.Add(f.Id("scalar"), TOpAggregationTraits{value, "max"});
                auto scalar = MakeIntrusive<TOpAggregate>(input, scalarTraits, TOrderedIUs<>{}, phase, false, f.Pos);
                scalar->ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(scalar->Props.Metadata->LogicalCard, phase == EOpPhase::Intermediate ? card : C::One);
                TAggregationIUs groupedTraits;
                groupedTraits.Add(f.Id("grouped"), TOpAggregationTraits{value, "max"});
                auto grouped = MakeIntrusive<TOpAggregate>(input, groupedTraits, TOrderedIUs<>{key}, phase, false, f.Pos);
                grouped->ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(grouped->Props.Metadata->LogicalCard, card);

                TOpGroupingSets single(grouped, {{key}}, {}, f.Pos);
                single.ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(single.Props.Metadata->LogicalCard, card);
                TOpGroupingSets mixed(grouped, {{key}, {}}, {}, f.Pos);
                mixed.ComputeMetadata(f.RboCtx, f.Props);
                const auto expected = phase != EOpPhase::Intermediate
                    ? (card == C::Zero ? C::One : C::OneOrMore)
                    : (card == C::Zero ? C::Zero : card == C::One || card == C::OneOrMore ? C::OneOrMore : C::ZeroOrMore);
                AssertLogicalCardinality(mixed.Props.Metadata->LogicalCard, expected);
                TOpGroupingSets emptySets(grouped, {{}, {}}, {}, f.Pos);
                emptySets.ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(emptySets.Props.Metadata->LogicalCard,
                    phase == EOpPhase::Intermediate ? expected : C::OneOrMore);
            }
        }
    }

    Y_UNIT_TEST(LogicalCardinalityLookupJoins) {
        using C = ELogicalCardinality;
        NTests::TIdTestContext f;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->KeyColumnNames = {"key", "subkey"};
        const auto key = f.Id("key");
        for (const auto card : {C::Zero, C::One, C::ZeroOrOne, C::OneOrMore, C::ZeroOrMore}) {
            auto input = f.Read({key});
            input->Props.Metadata.emplace();
            input->Props.Metadata->LogicalCard = card;
            for (const TString kind : {"Inner", "Left", "LeftSemi", "LeftOnly"}) {
                auto lookup = MakeIntrusive<TOpTableLookup>(input, f.Pos, input->TableCallable,
                    TUnorderedIUs{}, TOpTableLookup::TLookupKeys{{key, "key"}}, kind, std::nullopt);
                lookup->ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(lookup->Props.Metadata->LogicalCard, card == C::Zero ? C::Zero : C::ZeroOrMore);
                TOpIndexLookupJoin join(lookup, f.Pos, kind, TJoinIUs{});
                join.ComputeMetadata(f.RboCtx, f.Props);
                AssertLogicalCardinality(join.Props.Metadata->LogicalCard, C::ZeroOrMore);
            }
        }
    }

    Y_UNIT_TEST(LogicalCardinalityScalarSubqueryLimitKeepsOuterRow) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto scheme = tableSession.ExecuteSchemeQuery(
            "CREATE TABLE `/Root/t` (key Uint64, PRIMARY KEY(key));").GetValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const TString order : {"", " ORDER BY cnt"}) {
            const TString query = TStringBuilder() << R"(
                PRAGMA YqlSelect = 'force';
                DECLARE $n AS Uint64;
                DECLARE $skip AS Uint64;
                SELECT (SELECT COUNT(*) AS cnt FROM `/Root/t`
            )" << order << " LIMIT $n OFFSET $skip) AS value;";
            for (const ui64 count : {0, 1, 2}) {
                for (const ui64 offset : {0, 1}) {
                    const auto params = TParamsBuilder()
                        .AddParam("$n").Uint64(count).Build()
                        .AddParam("$skip").Uint64(offset).Build().Build();
                    const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)),
                        count && !offset ? "[[[0u]]]" : "[[#]]");
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(ReadStatisticsUseDefaultsForZeroTableEstimates, ColumnStore) {
        struct TCase {
            ui64 Rows;
            ui64 Bytes;
            double ExpectedRows;
            double ExpectedBytes;
        };
        const TCase cases[] = {
            {0, 0, 1000, 100000},
            {0, 4000, 1000, 100000},
            {10, 0, 1000, 100000},
            {10, 4000, 10, 4000},
            {1, 1, 1, 1},
        };
        for (const auto& test : cases) {
            NTests::TIdTestContext f;
            auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
            table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
            table.Metadata->DoesExist = true;
            table.Metadata->Kind = ColumnStore ? EKikimrTableKind::Olap : EKikimrTableKind::Datashard;
            table.Metadata->RecordsCount = test.Rows;
            table.Metadata->DataSize = test.Bytes;
            table.Metadata->Columns["key"].Id = 1;
            auto read = f.Read({f.Id("key")});
            read->ComputeMetadata(f.RboCtx, f.Props);
            read->ComputeStatistics(f.RboCtx, f.Props);

            UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->ERows, test.ExpectedRows);
            UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->EBytes, test.ExpectedBytes);
            UNIT_ASSERT_VALUES_EQUAL(table.Metadata->RecordsCount, test.Rows);
            UNIT_ASSERT_VALUES_EQUAL(table.Metadata->DataSize, test.Bytes);
        }
    }

    Y_UNIT_TEST(ReadStatisticsDefaultsBeforeAdjustments) {
        NTests::TIdTestContext f;
        auto& table = f.Tables->GetOrAddTable(f.KqpCtx.Cluster, "/Root", "/Root/table");
        table.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        table.Metadata->DoesExist = true;
        table.Metadata->Kind = EKikimrTableKind::Datashard;
        table.Metadata->RecordsCount = 0;
        table.Metadata->DataSize = 0;
        table.Metadata->Columns["key"].Id = 1;
        table.Metadata->Columns["value"].Id = 2;
        auto read = f.Read({f.Id("key")});
        read->ComputeMetadata(f.RboCtx, f.Props);
        read->ComputeStatistics(f.RboCtx, f.Props);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->ERows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->EBytes, 50000);

        read->OriginalPredicate = TExpression(f.ExprCtx.NewLambda(f.Pos,
            f.ExprCtx.NewArguments(f.Pos, {f.ExprCtx.NewArgument(f.Pos, "row")}),
            f.ExprCtx.NewCallable(f.Pos, "Bool", {f.ExprCtx.NewAtom(f.Pos, "false")})), &f.ExprCtx, &f.Props);
        read->ComputeStatistics(f.RboCtx, f.Props);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->ERows, 0);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->EBytes, 0);

        read->OriginalPredicate.reset();
        f.Config->OptOverrideStatistics = R"({"/Root/table": {"n_rows": 0, "byte_size": 84}})";
        read->ComputeStatistics(f.RboCtx, f.Props);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->ERows, 0);
        UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->EBytes, 42);
    }

    Y_UNIT_TEST(GlobalAggregateStatisticsEstimateOneRow) {
        for (const double inputRows : {0.0, 128.0}) {
            NTests::TIdTestContext f;
            const auto value = f.Id(), payload = f.Id(), result = f.Id(), alias = f.Id();
            auto read = f.Read({value, payload});
            read->Props.Metadata.emplace();
            read->Props.Metadata->ColumnsCount = 2;
            read->Props.Statistics.emplace();
            read->Props.Statistics->ERows = inputRows;
            read->Props.Statistics->EBytes = inputRows * 32;
            read->Props.Cost = 123;
            TAggregationIUs traits;
            traits.Add(result, TOpAggregationTraits{value, "max"});
            auto aggregate = MakeIntrusive<TOpAggregate>(read, std::move(traits),
                TOrderedIUs<>{}, EOpPhase::Undefined, false, f.Pos);

            aggregate->ComputeMetadata(f.RboCtx, f.Props);
            aggregate->ComputeStatistics(f.RboCtx, f.Props);
            UNIT_ASSERT(aggregate->Props.Metadata->LogicalCard == ELogicalCardinality::One);
            UNIT_ASSERT_VALUES_EQUAL(aggregate->Props.Statistics->ERows, 1);
            UNIT_ASSERT_VALUES_EQUAL(aggregate->Props.Statistics->EBytes, inputRows == 0 ? 8 : 16);
            UNIT_ASSERT_VALUES_EQUAL(*aggregate->Props.Cost, 123);
            UNIT_ASSERT_VALUES_EQUAL(read->Props.Statistics->ERows, inputRows);

            // Scalar-result projections must expose the corrected estimate to CBO.
            auto map = f.Copies(aggregate, {{alias, result}});
            map->ComputeMetadata(f.RboCtx, f.Props);
            map->ComputeStatistics(f.RboCtx, f.Props);
            UNIT_ASSERT_VALUES_EQUAL(map->Props.Statistics->ERows, 1);
            UNIT_ASSERT_VALUES_EQUAL(map->Props.Statistics->EBytes, inputRows == 0 ? 16 : 32);
        }
    }

    Y_UNIT_TEST(AggregateStatisticsUsesLogicalCardinality) {
        struct TCase {
            ELogicalCardinality Cardinality;
            double InputRows;
            double ExpectedRows;
        };
        const TCase cases[] = {
            {ELogicalCardinality::Zero, 128, 0},
            {ELogicalCardinality::ZeroOrOne, 128, 1},
            {ELogicalCardinality::ZeroOrOne, 0.25, 0.25},
            {ELogicalCardinality::ZeroOrOne, 0, 0},
            {ELogicalCardinality::One, 128, 1},
            {ELogicalCardinality::ZeroOrMore, 128, 128},
            {ELogicalCardinality::OneOrMore, 128, 128},
        };
        for (const auto& test : cases) {
            NTests::TIdTestContext f;
            const auto key = f.Id(), value = f.Id(), payload = f.Id(), result = f.Id();
            auto read = f.Read({key, value, payload});
            read->Props.Metadata.emplace();
            read->Props.Metadata->LogicalCard = test.Cardinality;
            read->Props.Metadata->ColumnsCount = 3;
            read->Props.Statistics.emplace();
            read->Props.Statistics->ERows = test.InputRows;
            read->Props.Statistics->EBytes = test.InputRows * 24;
            TAggregationIUs traits;
            traits.Add(result, TOpAggregationTraits{value, "max"});
            auto aggregate = MakeIntrusive<TOpAggregate>(read, std::move(traits),
                TOrderedIUs<>{key}, EOpPhase::Undefined, false, f.Pos);

            aggregate->ComputeMetadata(f.RboCtx, f.Props);
            aggregate->ComputeStatistics(f.RboCtx, f.Props);
            UNIT_ASSERT_VALUES_EQUAL(aggregate->Props.Statistics->ERows, test.ExpectedRows);
            UNIT_ASSERT_VALUES_EQUAL(aggregate->Props.Statistics->EBytes, test.ExpectedRows * 16);
        }
    }

    Y_UNIT_TEST(AggregateSeparatesSourceStatisticsAndHintIdentityFromProvenance) {
        NTests::TIdTestContext f;
        const auto key = f.Id("key"), copy = f.Id("copy");
        auto read = f.Read({key});
        read->Props.Metadata.emplace();
        read->Props.Metadata->SourceStatsColumns.Add(key);
        auto& lineage = f.Props.ColumnLineage;
        const auto relation = lineage.AddRelation("t", "/Root/table");
        lineage.Add(key, {.SourceAlias = "t", .TableName = "/Root/table", .ColumnName = "key", .Relation = relation});
        read->Props.Metadata->HintRelations.Add(key, relation);
        using TStatsMap = NYql::TOptimizerStatistics::TColumnStatMap;
        f.TypeCtx.ColumnStatisticsByTableName["/Root/table"] = MakeIntrusive<TStatsMap>(
            THashMap<TString, NYql::TColumnStatistics>{{"key", NYql::TColumnStatistics{}}});
        UNIT_ASSERT(BuildOptimizerStatistics(*read, lineage, false, f.TypeCtx).ColumnStatistics);

        auto aggregate = MakeIntrusive<TOpAggregate>(std::move(read), TAggregationIUs{},
            TOrderedIUs<>{key}, EOpPhase::Undefined, false, f.Pos);
        aggregate->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT_VALUES_EQUAL(lineage.Find(key)->TableName, "/Root/table");
        UNIT_ASSERT(aggregate->Props.Metadata->SourceStatsColumns.Empty());
        UNIT_ASSERT(!BuildOptimizerStatistics(*aggregate, lineage, false, f.TypeCtx).ColumnStatistics);
        UNIT_ASSERT(lineage.GetAliases(aggregate->Props.Metadata->HintRelations) == TVector<TString>{"_aggregate"});

        auto map = f.Copies(std::move(aggregate), {{copy, key}});
        map->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT_VALUES_EQUAL(lineage.Find(copy)->TableName, "/Root/table");
        UNIT_ASSERT(map->Props.Metadata->SourceStatsColumns.Empty());
        auto hub = TReplicate::Create(std::move(map), f.Pos, f.Props.InfoUnitRegistry);
        auto first = hub->AddOutput(), second = hub->AddOutput();
        second->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(second->Props.Metadata->SourceStatsColumns.Empty());
        UNIT_ASSERT(!BuildOptimizerStatistics(*second, lineage, false, f.TypeCtx).ColumnStatistics);
        UNIT_ASSERT(lineage.GetAliases(second->Props.Metadata->HintRelations) == TVector<TString>{"_aggregate"});
    }

    Y_UNIT_TEST(CopiesAndReplicateOutputsTranslateSourceStatisticsEligibility) {
        NTests::TIdTestContext f;
        const auto source = f.Id(), copy = f.Id();
        auto read = f.Read({source});
        read->Props.Metadata.emplace();
        read->Props.Metadata->SourceStatsColumns.Add(source);
        const auto relation = f.Props.ColumnLineage.AddRelation("t", "/Root/table");
        read->Props.Metadata->HintRelations.Add(source, relation);
        f.Props.ColumnLineage.Add(source, {.SourceAlias = "t", .TableName = "/Root/table", .ColumnName = "key", .Relation = relation});
        auto map = f.Copies(std::move(read), {{copy, source}});
        map->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(map->Props.Metadata->SourceStatsColumns == (TUnorderedIUs{source, copy}));
        auto hub = TReplicate::Create(std::move(map), f.Pos, f.Props.InfoUnitRegistry);
        auto first = hub->AddOutput(), second = hub->AddOutput();
        second->ComputeMetadata(f.RboCtx, f.Props);
        UNIT_ASSERT(second->Props.Metadata->SourceStatsColumns == second->GetOutputIUs());
        UNIT_ASSERT(!second->Props.Metadata->SourceStatsColumns.HasAny({source, copy}));
    }

    Y_UNIT_TEST(StatisticsBuilderRetainsEmptyTableBoundaryForMixedOutputs) {
        NTests::TIdTestContext f;
        const auto source = f.Id(), grouped = f.Id();
        auto boundary = f.Read({source, grouped});
        boundary->Props.Metadata.emplace();
        boundary->Props.Metadata->SourceStatsColumns.Add(source);
        const auto relation = f.Props.ColumnLineage.AddRelation("t", "/Root/table");
        for (const auto id : {source, grouped}) {
            f.Props.ColumnLineage.Add(id, {.SourceAlias = "t", .TableName = "/Root/table", .ColumnName = "key", .Relation = relation});
        }
        using TStatsMap = NYql::TOptimizerStatistics::TColumnStatMap;
        f.TypeCtx.ColumnStatisticsByTableName["/Root/table"] = MakeIntrusive<TStatsMap>(
            THashMap<TString, NYql::TColumnStatistics>{{"key", NYql::TColumnStatistics{}}});
        UNIT_ASSERT(!BuildOptimizerStatistics(*boundary, f.Props.ColumnLineage, false, f.TypeCtx).ColumnStatistics);
    }

    Y_UNIT_TEST(CBOTreeRecomputesPackedOutputIUs) {
        NTests::TIdTestContext f;
        const auto left = f.Id(), stale = f.Id(), current = f.Id();
        auto join = MakeIntrusive<TOpJoin>(f.Read({left}), f.Read({stale}), f.Pos, "Inner", TPairedIUs{});
        UNIT_ASSERT_VALUES_EQUAL(join->GetOutputIUs().Size(), 2);
        join->SetRightInput(f.Read({current}));
        auto tree = MakeIntrusive<TOpCBOTree>(std::move(join), f.Pos);
        auto* treePtr = tree.get();
        auto root = f.Root(std::move(tree), {{left, "left"}, {current, "current"}});
        UNIT_ASSERT(treePtr->GetOutputIUs() == (TUnorderedIUs{left, current}));
    }

    Y_UNIT_TEST(CopiedOperatorPropsDoNotReuseOutputIUs) {
        NTests::TIdTestContext f;
        const auto source = f.Id(), old = f.Id(), fresh = f.Id();
        TMapIUs oldDefinitions;
        oldDefinitions.Add(old, f.Constant());
        auto oldMap = MakeIntrusive<TOpMap>(f.Read({source}), f.Pos, std::move(oldDefinitions));
        UNIT_ASSERT_VALUES_EQUAL(oldMap->GetOutputIUs().Size(), 2);
        TMapIUs newDefinitions;
        newDefinitions.Add(fresh, f.Constant());
        auto newMap = MakeIntrusive<TOpMap>(oldMap->GetInput(), f.Pos, oldMap->Props, std::move(newDefinitions));
        UNIT_ASSERT(newMap->GetOutputIUs() == (TUnorderedIUs{source, fresh}));
    }

    Y_UNIT_TEST(MergeUnionAllFlattensLeftDeepChain) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), p = f.Id(), b = f.Id(), q = f.Id(), c = f.Id(), r = f.Id();
        const auto innerA = f.Id(), innerP = f.Id(), outA = f.Id(), outP = f.Id();
        auto first = f.Read({a, p}), second = f.Read({b, q}), third = f.Read({c, r});
        const TVector<IOperator*> leaves{first.get(), second.get(), third.get()};
        auto inner = f.Union(std::move(first), std::move(second), {{innerA, a, b}, {innerP, p, q}});
        auto outer = f.Union(std::move(inner), std::move(third), {{outA, innerA, c}, {outP, innerP, r}});
        auto* merged = outer.get();
        auto root = f.Root(std::move(outer), {{outA, "a"}, {outP, "payload"}});
        UNIT_ASSERT(TMergeUnionAllRule().MatchAndApply(root->MutableChild(0), f.RboCtx, root->PlanProps));
        UNIT_ASSERT_C(root->GetInput().Get() == merged, root->PlanToString(f.ExprCtx));
        UNIT_ASSERT_VALUES_EQUAL(merged->GetChildCount(), 3);
        for (size_t i = 0; i < leaves.size(); ++i) {
            UNIT_ASSERT_C(merged->GetChild(i).Get() == leaves[i], root->PlanToString(f.ExprCtx));
        }
        UNIT_ASSERT(merged->GetColumns().Keys() == (TUnorderedIUs{outA, outP}));
        UNIT_ASSERT(merged->GetColumns().Find(outA)->Inputs == (TUnionInputRow{{a, b, c}}.Inputs));
        UNIT_ASSERT(merged->GetColumns().Find(outP)->Inputs == (TUnionInputRow{{p, q, r}}.Inputs));
    }

    Y_UNIT_TEST(MergeUnionAllFlattensNestedBranches) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), c = f.Id(), d = f.Id(), left = f.Id(), right = f.Id(), output = f.Id();
        auto first = f.Read({a}), second = f.Read({b}), third = f.Read({c}), fourth = f.Read({d});
        const TVector<IOperator*> leaves{first.get(), second.get(), third.get(), fourth.get()};
        auto outer = f.Union(f.Union(std::move(first), std::move(second), {{left, a, b}}),
            f.Union(std::move(third), std::move(fourth), {{right, c, d}}), {{output, left, right}});
        auto* merged = outer.get();
        auto root = f.Root(std::move(outer), {{output, "a"}});
        UNIT_ASSERT(TMergeUnionAllRule().MatchAndApply(root->MutableChild(0), f.RboCtx, root->PlanProps));
        UNIT_ASSERT_C(root->GetInput().Get() == merged, root->PlanToString(f.ExprCtx));
        UNIT_ASSERT_VALUES_EQUAL(merged->GetChildCount(), 4);
        for (size_t i = 0; i < leaves.size(); ++i) {
            UNIT_ASSERT_C(merged->GetChild(i).Get() == leaves[i], root->PlanToString(f.ExprCtx));
        }
        UNIT_ASSERT(merged->GetColumns().Find(output)->Inputs == (TUnionInputRow{{a, b, c, d}}.Inputs));
    }

    Y_UNIT_TEST(MergeUnionAllKeepsOrderedUnion) {
        for (const bool innerOrdered : {false, true}) {
            NTests::TIdTestContext f;
            const auto a = f.Id(), b = f.Id(), c = f.Id(), innerId = f.Id(), output = f.Id();
            auto inner = f.Union(f.Read({a}), f.Read({b}), {{innerId, a, b}}, innerOrdered);
            auto* innerPtr = inner.get();
            auto outer = f.Union(std::move(inner), f.Read({c}), {{output, innerId, c}}, !innerOrdered);
            auto root = f.Root(std::move(outer), {{output, "a"}});
            UNIT_ASSERT(!TMergeUnionAllRule().MatchAndApply(root->MutableChild(0), f.RboCtx, root->PlanProps));
            UNIT_ASSERT_VALUES_EQUAL(root->GetInput()->GetChildCount(), 2);
            UNIT_ASSERT_C(root->GetInput()->GetChild(0).Get() == innerPtr, root->PlanToString(f.ExprCtx));
        }
    }

    Y_UNIT_TEST(MergeUnionAllKeepsSharedUnion) {
        NTests::TIdTestContext f;
        const auto a = f.Id(), b = f.Id(), innerId = f.Id(), output = f.Id();
        auto hub = TReplicate::Create(f.Union(f.Read({a}), f.Read({b}), {{innerId, a, b}}),
            f.Pos, f.Props.InfoUnitRegistry);
        auto left = hub->AddOutput(), right = hub->AddOutput();
        const auto local = *right->GetRebindings().Find(innerId);
        auto root = f.Root(f.Union(std::move(left), std::move(right), {{output, innerId, local}}), {{output, "a"}});
        UNIT_ASSERT(!TMergeUnionAllRule().MatchAndApply(root->MutableChild(0), f.RboCtx, root->PlanProps));
        UNIT_ASSERT_VALUES_EQUAL(root->GetInput()->GetChildCount(), 2);
        UNIT_ASSERT_C(root->GetInput()->GetChild(0)->Kind == EOperator::Replicate, root->PlanToString(f.ExprCtx));
        UNIT_ASSERT_C(root->GetInput()->GetChild(1)->Kind == EOperator::Replicate, root->PlanToString(f.ExprCtx));
        UNIT_ASSERT(hub->GetInput()->Kind == EOperator::UnionAll);
    }

    Y_UNIT_TEST_TWIN(ColumnStatistics, ColumnStore) {
        auto enableNewRbo = [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableTableServiceConfig()->SetEnableNewRBO(true);
            settings.AppConfig->MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
            // Fallback is enabled, because analyze uses UDAF which are not supported in NEW RBO.
            settings.AppConfig->MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
            settings.AppConfig->MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
            settings.AppConfig->MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
            settings.AppConfig->MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        };

        TTestEnv env(1, 1, true, enableNewRbo);
        CreateDatabase(env, "Database");
        TTableClient client(env.GetDriver());
        auto session = client.CreateSession().GetValueSync().GetSession();

        TString schemaQ = R"(
            CREATE TABLE `/Root/Database/t1` (
                a Int64 NOT NULL,
                b Int64,
                primary key(a)
            )
        )";

        if (ColumnStore) {
            schemaQ += R"(WITH (STORE = column))";
        }
        schemaQ += ";";

        auto result = session.ExecuteSchemeQuery(schemaQ).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        NYdb::TValueBuilder rowsTable;
        rowsTable.BeginList();
        for (size_t i = 0, e = (1 << 4); i < e; ++i) {
            rowsTable.AddListItem()
                .BeginStruct()
                .AddMember("a").Int64(i)
                .AddMember("b").Int64(i + 1)
                .EndStruct();
        }
        rowsTable.EndList();

        auto resultUpsert = client.BulkUpsert("/Root/Database/t1", rowsTable.Build()).GetValueSync();
        UNIT_ASSERT_C(resultUpsert.IsSuccess(), resultUpsert.GetIssues().ToString());

        result = session.ExecuteSchemeQuery(Sprintf(R"(ANALYZE `Root/%s/%s`)", "Database", "t1")).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        std::vector<std::string> queries = {
            R"(
                PRAGMA YqlSelect = 'force';
                select t1.a, t1.b from `/Root/Database/t1` as t1 where t1.a > 10;
            )",
        };

        auto session2 = client.GetSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < queries.size(); ++i) {
            const auto& query = queries[i];
            auto result = session2.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    

    // Regression: Aggregate::ComputeMetadata was copying input metadata instead of starting
    // fresh, leaking its KeyColumns into the input Map. Repros with TPCH Q21 pattern.
    Y_UNIT_TEST(AggregateKeyColumnsNotLeakedToInputMap) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/items` (
                order_id Int64 NOT NULL,
                line_id  Int64 NOT NULL,
                sup_id   Int64 NOT NULL,
                late     Int64 NOT NULL,
                PRIMARY KEY (order_id, line_id)
            ) WITH (Store = Column);
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(R"(
            SELECT i1.sup_id, COUNT(*) AS cnt
            FROM `/Root/items` AS i1
            WHERE i1.late = 1
              AND EXISTS (
                  SELECT * FROM `/Root/items` AS i2
                  WHERE i2.order_id = i1.order_id AND i2.sup_id != i1.sup_id
              )
              AND NOT EXISTS (
                  SELECT * FROM `/Root/items` AS i3
                  WHERE i3.order_id = i1.order_id AND i3.sup_id != i1.sup_id AND i3.late = 1
              )
            GROUP BY i1.sup_id
            ORDER BY cnt DESC, i1.sup_id;
        )", NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain))
            .ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

/*
    Y_UNIT_TEST(MapAliasCleanupComplexQuery) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
        CreateTablesFromPath(tableSession, BenchmarkSchemaPathPrefix[EBenchType::TPCH], BenchmarkSchemaPath[EBenchType::TPCH], true);

        const TString query = R"(
            PRAGMA YqlSelect = 'force';
            PRAGMA AnsiImplicitCrossJoin;

            $zero_i32 = cast(0 as Int32);
            $zero_i64 = cast(0 as Int64);
            $one_i64 = cast(1 as Int64);
            $two_i64 = cast(2 as Int64);

            $c0 = (
                SELECT
                    c.c_custkey AS c_k,
                    c.c_nationkey AS c_nkey,
                    c.c_custkey AS c_amount,
                    c.c_custkey + $one_i64 AS c_metric
                FROM `/Root/customer` AS c
                WHERE c.c_custkey > $zero_i64
                ORDER BY c.c_custkey
                LIMIT 1000
            );

            $s0 = (
                SELECT
                    s.s_suppkey AS s_k,
                    s.s_nationkey AS s_nkey,
                    s.s_suppkey AS s_amount,
                    s.s_suppkey + $two_i64 AS s_metric
                FROM `/Root/supplier` AS s
                WHERE EXISTS (
                    SELECT *
                    FROM `/Root/nation` AS n
                    WHERE n.n_nationkey == s.s_nationkey
                        AND n.n_name IS NOT NULL
                )
            );

            $inner_j = (
                SELECT
                    c_k AS k,
                    s_k AS supplier_key,
                    c_nkey AS nkey,
                    c_amount + s_amount AS amount,
                    c_metric + s_metric AS metric
                FROM $c0, $s0
                WHERE c_nkey == s_nkey
            );

            $left_j = (
                SELECT
                    k,
                    nkey,
                    amount,
                    metric + cast(coalesce(ps_availqty, $zero_i32) as Int64) AS metric2
                FROM $inner_j
                LEFT JOIN `/Root/partsupp` AS partsupp
                    ON supplier_key == partsupp.ps_suppkey
            );

            $agg = (
                SELECT
                    nkey AS k,
                    MAX(metric2 + amount) AS sort_metric
                FROM $left_j
                GROUP BY nkey
            );

            $unioned = (
                SELECT k, sort_metric
                FROM $agg

                UNION ALL

                SELECT
                    cast(n.n_nationkey as Int32?) AS k,
                    cast(n.n_nationkey as Int64) AS sort_metric
                FROM `/Root/nation` AS n
            );

            SELECT
                k AS result_key,
                k + $one_i64 AS result_amount
            FROM $unioned
            ORDER BY sort_metric DESC
            LIMIT 10;
        )";

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(query,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
        ).ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats()->GetPlan().has_value(), "Missing explain plan");

        const auto plan = TString{*result.GetStats()->GetPlan()};
        const auto simplifiedPlan = GetSimplifiedPlan(plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "JoinKind", "Inner"), plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "JoinKind", "Left"), plan);
        UNIT_ASSERT_C(FindAggregation(simplifiedPlan, "max"), plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "Name", "UnionAll"), plan);
        UNIT_ASSERT_C(FindOperatorByStringField(simplifiedPlan, "Name", "TopSort") || FindOperatorByStringField(simplifiedPlan, "Name", "Sort"), plan);
        UNIT_ASSERT_C(plan.Contains("Join"), plan);
    }
    */

}

} // namespace NKikimr::NKqp
