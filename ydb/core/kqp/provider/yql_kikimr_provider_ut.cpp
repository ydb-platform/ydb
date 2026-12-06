#include "generated_columns/generated_column.h"
#include "generated_columns/row_expression_determinism.h"
#include "generated_columns/row_expression_udf_determinism.h"
#include "yql_kikimr_provider_impl.h"
#include "yql_kikimr_provider.h"
#include "yql_kikimr_settings.h"

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/library/testlib/helpers.h>

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>
#include <yql/essentials/sql/v1/translation/context.h>
#include <yql/essentials/sql/v1/translation/source.h>

namespace NYql {

namespace {

using namespace NSQLTranslationV1;

TContext CreateDefaultParserContext(NYql::TIssues& issues) {
    NSQLTranslation::TTranslationSettings settings;
    settings.DefaultCluster = "/Cluster";
    settings.AssumeYdbOnClusterWithSlash = true;

    NSQLTranslationV1::TLexers lexers;
    NSQLTranslationV1::TParsers parsers;
    static const NSQLTranslation::TParsedTokenList emptyTokens;
    return TContext(lexers, parsers, settings, { /* hints */ }, emptyTokens, issues);
}

TAstNode* CreateAlterTable(TContext& parserContext, const TString& tableName, const TAlterTableParameters& params) {
    TTableRef tableRef(tableName, parserContext.Scoped->CurrService, parserContext.Scoped->CurrCluster, {});
    {
        TDeferredAtom tableAtom(parserContext.Pos(), tableName);
        tableRef.Keys = BuildTableKey(parserContext.Pos(), tableRef.Service, tableRef.Cluster, tableAtom, {});
    }

    auto alterTableNode = BuildAlterTable(parserContext.Pos(), tableRef, params, parserContext.Scoped);
    UNIT_ASSERT_C(alterTableNode, parserContext.Issues.ToString());
    UNIT_ASSERT_C(alterTableNode->Init(parserContext, nullptr), parserContext.Issues.ToString());
    TAstNode* alterTableAst = alterTableNode->Translate(parserContext);
    UNIT_ASSERT_C(alterTableAst, parserContext.Issues.ToString());

    UNIT_ASSERT_C(alterTableAst->IsList()
        && alterTableAst->GetChildrenCount() > 1
        && alterTableAst->GetChild(1)->IsList()
        && alterTableAst->GetChild(1)->GetChildrenCount() > 1
        && alterTableAst->GetChild(1)->GetChild(1),
        alterTableAst->ToString()
    );
    // this child represents the world
    return alterTableAst->GetChild(1)->GetChild(1);
}

void Find(const TAstNode* node, const std::function<bool(const TAstNode*)>& predicate) {
    if (predicate(node)) {
        return;
    }
    if (node->IsList()) {
        for (auto* child : node->GetChildren()) {
            Find(child, predicate);
        }
    }
}

size_t CountOccurrences(TStringBuf text, TStringBuf needle) {
    size_t count = 0;
    size_t pos = 0;
    while ((pos = text.find(needle, pos)) != TStringBuf::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

struct TRowExpressionFixture : NUnitTest::TBaseFixture {
    TExprContext Ctx;
    const TPositionHandle Pos{};
    const TExprNode::TPtr Row = Ctx.NewArgument(Pos, "row");

    TExprNode::TPtr Member(TStringBuf name = "value") {
        return Ctx.NewCallable(Pos, "Member", {Row, Ctx.NewAtom(Pos, name)});
    }
};

TIntrusivePtr<NKikimr::NMiniKQL::IMutableFunctionRegistry> CreateStaticUdfRegistry(TTypeAnnotationContext& types) {
    using namespace NKikimr::NMiniKQL;
    auto registry = CreateFunctionRegistry(CreateBuiltinRegistry())->Clone();
    FillStaticModules(*registry);
    types.UdfResolver = NCommon::CreateSimpleUdfResolver(registry.Get());
    return registry;
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KikimrProvider) {
    Y_UNIT_TEST_F(RowDeterminismChecksArgumentIdentityAndScope, TRowExpressionFixture) {
        const auto argument = Ctx.NewArgument(Pos, Row->Content());
        const auto member = Member();
        const auto sum = Ctx.NewCallable(Pos, "+", {member, argument});
        const auto lambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {argument}), TExprNode::TPtr(sum));
        const auto call = Ctx.NewCallable(Pos, "Apply", {lambda, member});

        using enum ERowExpressionDeterminism;
        UNIT_ASSERT(AnalyzeRowExpression(*call, *Row).Result == RowDeterministic);

        const auto escaped = Ctx.NewCallable(Pos, "AsTuple", {call, sum});
        const auto finding = AnalyzeRowExpression(*escaped, *Row);
        UNIT_ASSERT(finding.Result == Unknown);
        UNIT_ASSERT_VALUES_EQUAL(finding.Node, argument.Get());
        UNIT_ASSERT(AnalyzeRowExpression(*Row, *Row).Result == Unknown);
    }

    Y_UNIT_TEST_F(RowDeterminismChecksEachCallableBinding, TRowExpressionFixture) {
        const auto value = Member();
        const auto target = Ctx.NewArgument(Pos, "target");
        const auto invoke = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {target}),
            Ctx.NewCallable(Pos, "Apply", {target, value}));

        const auto argument = Ctx.NewArgument(Pos, "argument");
        const auto identity = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {argument}), TExprNode::TPtr(argument));
        const auto valid = Ctx.NewCallable(Pos, "Apply", {invoke, identity});
        UNIT_ASSERT(AnalyzeRowExpression(*valid, *Row).Result == ERowExpressionDeterminism::RowDeterministic);

        const auto opaque = Ctx.NewCallable(Pos, "Udf", {Ctx.NewAtom(Pos, "UnknownModule.Score")});
        const auto unknown = Ctx.NewCallable(Pos, "Apply", {invoke, opaque});
        const auto both = Ctx.NewList(Pos, {valid, unknown});
        const auto finding = AnalyzeRowExpression(*both, *Row);
        UNIT_ASSERT(finding.Result == ERowExpressionDeterminism::Unknown);
        UNIT_ASSERT_VALUES_EQUAL(finding.Node, opaque.Get());
    }

    Y_UNIT_TEST_F(RowDeterminismLimitsWorkAcrossLambdaCalls, TRowExpressionFixture) {
        const auto argument = Ctx.NewArgument(Pos, "value");
        const auto identity = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {argument}), TExprNode::TPtr(argument));
        const auto value = Member();

        constexpr size_t callCount = 50'000;
        TExprNodeList calls;
        calls.reserve(callCount);
        for (size_t i = 0; i < callCount; ++i) {
            calls.push_back(Ctx.NewCallable(Pos, "Apply", {identity, value}));
        }

        const auto tuple = Ctx.NewList(Pos, std::move(calls));
        const auto finding = AnalyzeRowExpression(*tuple, *Row);
        UNIT_ASSERT(!ReportGeneratedColumnDeterminism(finding, "result", Ctx));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "too complex to check for determinism");
    }

    Y_UNIT_TEST_F(RowDeterminismPrefersFirstNonRepeatableOperation, TRowExpressionFixture) {
        const auto randomPos = Ctx.AppendPosition(TPosition(17, 3));
        const auto random = Ctx.NewCallable(randomPos, "RandomNumber", {});
        const auto clock = Ctx.NewCallable(Pos, "Now", {});
        const auto wrapper = Ctx.NewCallable(Pos, "UnknownCallable", {random, random, clock});

        const auto finding = AnalyzeRowExpression(*wrapper, *Row);
        UNIT_ASSERT(finding.Result == ERowExpressionDeterminism::ContainsNonRepeatableOperation);
        UNIT_ASSERT_VALUES_EQUAL(finding.Node, random.Get());
        UNIT_ASSERT(!ReportGeneratedColumnDeterminism(finding, "result", Ctx));

        const auto issues = Ctx.IssueManager.GetIssues();
        UNIT_ASSERT(!issues.begin()->Position);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(),
            "Generated column result expression must be deterministic, but it contains a non-repeatable operation: RandomNumber");
    }

    Y_UNIT_TEST_F(RowDeterminismRequiresTrustedJsonBinding, TRowExpressionFixture) {
        const auto json = Member("document");
        const auto udf = Ctx.NewCallable(Pos, "Udf", {Ctx.NewAtom(Pos, "Json2.Parse"), Ctx.NewCallable(Pos, "Void", {})});
        const auto call = Ctx.NewCallable(Pos, "Apply", {udf, json});

        using enum ERowExpressionDeterminism;
        UNIT_ASSERT(AnalyzeRowExpression(*call, *Row).Result == Unknown);

        TTypeAnnotationContext types;
        auto registry = CreateStaticUdfRegistry(types);
        types.UserDataStorage = MakeIntrusive<TUserDataStorage>(nullptr, TUserDataTable(), nullptr, nullptr);
        UNIT_ASSERT(AnalyzeRowExpression(*call, *Row, &types, registry.Get()).Result == RowDeterministic);

        auto typed = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {Row}), TExprNode::TPtr(call));
        const auto* jsonType = Ctx.MakeType<TDataExprType>(EDataSlot::Json);
        const auto* rowType = Ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
            Ctx.MakeType<TItemExprType>("document", jsonType),
        });
        UNIT_ASSERT(UpdateLambdaAllArgumentsTypes(typed, {rowType}, Ctx));
        UNIT_ASSERT_C(InstantAnnotateTypes(typed, Ctx, false, types), Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(CheckResolvedRowExpression(typed->Tail(), &types, registry.Get()).Result == RowDeterministic);

        const auto random = Ctx.NewCallable(Pos, "Random", {});
        const auto withRandom = Ctx.NewCallable(Pos, "Apply", {udf, random});
        UNIT_ASSERT_VALUES_EQUAL(AnalyzeRowExpression(*withRandom, *Row, &types, registry.Get()).Node, random.Get());

        const auto configured = Ctx.NewCallable(Pos, "Udf", {udf->HeadPtr(), json});
        UNIT_ASSERT(AnalyzeRowExpression(*configured, *Row, &types, registry.Get()).Result == Unknown);

        types.UdfModules.emplace("Json2", TUdfInfo{.FileAlias = "import.so", .Prefix = {}});
        UNIT_ASSERT(AnalyzeRowExpression(*call, *Row, &types, registry.Get()).Result == Unknown);
    }

    Y_UNIT_TEST(RowDeterminismRejectsDsvSerialization) {
        using enum ERowUdfDeterminism;

        TTypeAnnotationContext types;
        auto registry = CreateStaticUdfRegistry(types);
        UNIT_ASSERT(registry->GetModuleFunctions("Dsv").contains("Serialize"));

        TExprContext ctx;
        const auto pos = TPositionHandle();
        const auto classify = [&](TStringBuf name) {
            auto udf = ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, name), ctx.NewCallable(pos, "Void", {})});
            return ClassifyRowUdf(*udf, &types, registry.Get());
        };

        UNIT_ASSERT(classify("Dsv.Parse") == Deterministic);
        UNIT_ASSERT(classify("Dsv.Serialize") == Unknown);
    }

    Y_UNIT_TEST_F(RowDeterminismRejectsContextAndUnresolvedCallables, TRowExpressionFixture) {
        using enum ERowExpressionDeterminism;
        for (const TStringBuf name : {"CurrentAuthenticatedUser", "CurrentOperationId", "CurrentActorId",
                "HostRuntimeSetting", "UdfRuntimeSetting", "SecureParam", "KqlSequencer"})
        {
            const auto body = Ctx.NewCallable(Pos, name, {});
            UNIT_ASSERT_C(AnalyzeRowExpression(*body, *Row).Result == ContainsNonRepeatableOperation, name);
        }

        const auto literal = Ctx.NewCallable(Pos, "String", {Ctx.NewAtom(Pos, "alice")});
        UNIT_ASSERT(AnalyzeRowExpression(*literal, *Row).Result == RowDeterministic);

        const auto script = Ctx.NewCallable(Pos, "ScriptUdf", {Ctx.NewAtom(Pos, "Python3")});
        UNIT_ASSERT(AnalyzeRowExpression(*script, *Row).Result == Unknown);

        const auto argument = Ctx.NewArgument(Pos, "target");
        const auto call = Ctx.NewCallable(Pos, "Apply", {argument, literal});
        const auto lambda = Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {argument}), TExprNode::TPtr(call));
        UNIT_ASSERT_VALUES_EQUAL(AnalyzeRowExpression(*lambda, *Row).Node, call.Get());

        const auto resolvedPg = Ctx.NewCallable(Pos, "PgResolvedOp", {});
        UNIT_ASSERT(CheckResolvedRowExpression(*resolvedPg).Result == Unknown);

        const auto effect = Ctx.NewCallable(Pos, "Udf", {});
        effect->SetSideEffects(ESideEffects::General);
        const auto parent = Ctx.NewCallable(Pos, "Apply", {effect, literal});
        parent->UpdateSideEffectsFromChildren();
        UNIT_ASSERT_VALUES_EQUAL(CheckResolvedRowExpression(*parent).Node, effect.Get());
    }

    Y_UNIT_TEST_F(RowDeterminismAcceptsInternalUnwrap, TRowExpressionFixture) {
        const auto optional = Member();
        const auto unwrap = Ctx.NewCallable(Pos, "Unwrap", {optional});

        using enum ERowExpressionDeterminism;
        UNIT_ASSERT(AnalyzeRowExpression(*unwrap, *Row).Result == RowDeterministic);
        UNIT_ASSERT(CheckResolvedRowExpression(*unwrap).Result == RowDeterministic);
    }

    Y_UNIT_TEST(DefaultCompileTimeEvaluationRejectsRuntimeInputs) {
        TExprContext ctx;
        TTypeAnnotationContext types;
        const auto pos = TPositionHandle();
        const auto* type = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        auto argument = ctx.NewArgument(pos, "x");
        auto arguments = ctx.NewArguments(pos, {argument});
        auto identity = ctx.NewLambda(pos, std::move(arguments), std::move(argument));
        UNIT_ASSERT(UpdateLambdaAllArgumentsTypes(identity, {type}, ctx));
        UNIT_ASSERT(InstantAnnotateTypes(identity, ctx, false, types));
        UNIT_ASSERT(CanEvaluateDefaultAtCompileTime(*identity));
        UNIT_ASSERT(!CanEvaluateDefaultAtCompileTime(identity->Head().Head()));
        for (const TStringBuf callable : {"RandomNumber", "CurrentUtcTimestamp", "CurrentActorId",
                "HostRuntimeSetting", "UdfRuntimeSetting", "Parameter"})
        {
            auto node = ctx.NewCallable(pos, callable, {});
            node->SetTypeAnn(type);
            UNIT_ASSERT_C(!CanEvaluateDefaultAtCompileTime(*node), callable);
        }
    }

    Y_UNIT_TEST(DefaultExpressionBatchCompilesInProjectionOrder) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;

        const TVector<TString> expressions = {
            "RandomNumber(1) * 0ul + 11ul -- trailing comment",
            "(RandomNumber(2) * 0ul + 2ul) IN AsList(1ul, NULL)",
        };
        const TVector<TString> columnNames = {"default_number", "default_bool"};
        const TString query = AssembleDefaultQuery(expressions);

        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "SELECT"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "AsTuple"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "__yql_generated_column_source"), 0);
        UNIT_ASSERT_C(query.find("11ul") < query.find("AsList"), query);

        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Ddl, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        auto lambdas = CompileDefaultExprs(query, columnNames, ctx, settings, modules);
        UNIT_ASSERT_C(lambdas, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(lambdas->size(), expressions.size());

        const auto& in = lambdas->back()->Tail();
        UNIT_ASSERT(in.IsCallable("SqlIn"));
        UNIT_ASSERT(HasSetting(in.Tail(), "ansi"));

        for (const auto& lambda : *lambdas) {
            THashSet<TString> refs;
            CollectColumnRefs(lambda->Tail(), &lambda->Head().Head(), refs);
            UNIT_ASSERT(refs.empty());
        }
    }

    Y_UNIT_TEST(ScalarDefaultExpressionUsesAnsiIn) {
        const auto config = MakeIntrusive<TKikimrConfiguration>();
        const TString query = AssembleDefaultQuery(TString("2 NOT IN (1, NULL)"));
        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Ddl, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        const auto lambda = CompileDefaultExpr(query, "v", ctx, settings, {});
        UNIT_ASSERT_C(lambda, ctx.IssueManager.GetIssues().ToString());
        const auto& negate = lambda->Tail();
        UNIT_ASSERT(negate.IsCallable("Not"));
        const auto& in = negate.Head();
        UNIT_ASSERT(in.IsCallable("SqlIn"));
        UNIT_ASSERT(HasSetting(in.Tail(), "ansi"));
    }

    Y_UNIT_TEST(SingleDefaultExpressionUsesScalarCompilation) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;

        const TVector<TString> expressions = {"RandomNumber(1) * 0ul + 11ul"};
        const TVector<TString> columnNames = {"default_number"};
        const TString query = AssembleDefaultQuery(expressions);
        UNIT_ASSERT_VALUES_EQUAL(query, "SELECT RandomNumber(1) * 0ul + 11ul;");

        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Query, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        auto lambdas = CompileDefaultExprs(query, columnNames, ctx, settings, modules);
        UNIT_ASSERT_C(lambdas, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(lambdas->size(), 1);
        UNIT_ASSERT(!lambdas->front()->Tail().IsList());
    }

    Y_UNIT_TEST(GeneratedExpressionBatchCompilesInProjectionOrder) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;

        const TVector<TString> expressions = {
            "left_value + 1",
            "right_value + 2 -- trailing comment",
        };
        const TVector<TString> columnNames = {"generated_left", "generated_right"};
        const TString query = AssembleGeneratedQuery(expressions);

        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "SELECT"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "AsTuple"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountOccurrences(query, "__yql_generated_column_source"), 1);
        UNIT_ASSERT_C(query.find("left_value") < query.find("right_value"), query);

        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Query, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        auto lambdas = CompileGeneratedExprs(query, columnNames, ctx, settings, modules);
        UNIT_ASSERT_C(lambdas, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(lambdas->size(), expressions.size());

        for (size_t i = 0; i < lambdas->size(); ++i) {
            THashSet<TString> refs;
            const auto& lambda = lambdas->at(i);
            CollectColumnRefs(lambda->Tail(), &lambda->Head().Head(), refs);
            UNIT_ASSERT_VALUES_EQUAL(refs.size(), 1);
            UNIT_ASSERT(refs.contains(i == 0 ? "left_value" : "right_value"));
        }
    }

    Y_UNIT_TEST(StoredGeneratedExpressionIsNotRevalidated) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;
        const TVector<TString> names = {"generated_value"};
        const TString sql = AssembleGeneratedQuery(TString("YQL::AssumeStrict(k)"));
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Query, "/Root", sql, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        TExprContext ddl;
        UNIT_ASSERT(!CompileGeneratedExprForValidation(sql, names.front(), ddl, settings, modules));
        UNIT_ASSERT_STRING_CONTAINS(ddl.IssueManager.GetIssues().ToString(), "does not support explicit AssumeStrict");

        TExprContext dml;
        auto lambdas = CompileGeneratedExprs(sql, names, dml, settings, modules);
        UNIT_ASSERT_C(lambdas, dml.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(lambdas->front()->Tail().IsCallable("AssumeStrict"));
    }

    Y_UNIT_TEST(SingleGeneratedExpressionUsesScalarCompilation) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;

        const TVector<TString> expressions = {"left_value + 1"};
        const TVector<TString> columnNames = {"generated_value"};
        const TString query = AssembleGeneratedQuery(expressions);
        UNIT_ASSERT_VALUES_EQUAL(query, "SELECT left_value + 1 FROM `__yql_generated_column_source`;");

        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Query, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        auto lambdas = CompileGeneratedExprs(query, columnNames, ctx, settings, modules);
        UNIT_ASSERT_C(lambdas, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(lambdas->size(), 1);
        UNIT_ASSERT(!lambdas->front()->Tail().IsList());

        THashSet<TString> refs;
        CollectColumnRefs(lambdas->front()->Tail(), &lambdas->front()->Head().Head(), refs);
        UNIT_ASSERT_VALUES_EQUAL(refs.size(), 1);
        UNIT_ASSERT(refs.contains("left_value"));
    }

    Y_UNIT_TEST(ColumnExpressionBatchRejectsProjectionCountMismatch) {
        auto config = MakeIntrusive<TKikimrConfiguration>();
        IModuleResolver::TPtr modules;

        const TVector<TString> expressions = {"1", "2"};
        const TString query = AssembleDefaultQuery(expressions);

        TExprContext ctx;
        NKikimr::NKqp::TKqpTranslationSettingsBuilder settings(
            EKikimrQueryType::Query, "/Root", query, config->GetYqlBindingsMode(), nullptr);
        settings.SetFromConfig(*config);

        const TVector<TString> columnNames = {"only_one"};
        UNIT_ASSERT(!CompileDefaultExprs(query, columnNames, ctx, settings, modules));
        UNIT_ASSERT_STRING_CONTAINS(
            ctx.IssueManager.GetIssues().ToString(),
            "Column expression batch expected 1 projection, but got 2");
    }

    Y_UNIT_TEST_TWIN(CreateGeneratedColumnMetadataOutlivesContext, Stored) {
        for (bool newRbo : {false, true}) {
            auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
            auto config = MakeIntrusive<TKikimrConfiguration>();
            config->SetEnableNewRBO(newRbo);
            config->SetEnableIndexStreamWrite(true);
            config->FeatureFlags.SetEnableGeneratedStored(true);
            config->FeatureFlags.SetEnableGeneratedVirtual(true);

            // CREATE's asynchronous gateway callback can retain both of these
            // after publishing completion and allowing the compiler to tear down.
            TKikimrTableMetadataPtr metadata;
            TIntrusivePtr<TKikimrSessionContext> session;
            {
                TExprContext ctx;
                auto types = MakeIntrusive<TTypeAnnotationContext>();
                session = MakeIntrusive<TKikimrSessionContext>(registry.Get(), config,
                    CreateDefaultTimeProvider(), CreateDeterministicRandomProvider(1), nullptr);
                session->Query().Type = EKikimrQueryType::Query;
                auto& table = session->Tables().GetOrAddTable("kikimr", "/Root", "/Root/Generated");
                table.Metadata = MakeIntrusive<TKikimrTableMetadata>("kikimr", "/Root/Generated");
                table.Metadata->DoesExist = false;

                const TPositionHandle pos;
                const auto atom = [&](TStringBuf value) { return ctx.NewAtom(pos, value); };
                const auto list = [&](TExprNode::TListType items = {}) { return ctx.NewList(pos, std::move(items)); };
                auto type = ctx.NewCallable(pos, "OptionalType", {ctx.NewCallable(pos, "DataType", {atom("Int32")})});
                type->SetTypeAnn(ctx.MakeType<TTypeExprType>(ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Int32))));
                auto generated = list({atom("generated"), list({atom("expression"), atom("k + 1"), atom(Stored ? "stored" : "virtual")})});
                auto columns = list({
                    list({atom("k"), type}),
                    list({atom("g"), type, list({atom("constraints"), list({generated})})})});
                auto world = ctx.NewWorld(pos);
                world->SetTypeAnn(ctx.MakeType<TWorldExprType>());
                auto create = ctx.NewCallable(pos, "KiCreateTable!", {
                    world, ctx.NewCallable(pos, "DataSink", {atom("kikimr"), atom("kikimr")}),
                    atom("/Root/Generated"), columns, list({atom("k")}),
                    list(), list(), list(), list(), list(), list(),
                    atom("table"), atom("false"), atom("0"), atom("0"), list()});

                auto transformer = CreateKiSinkTypeAnnotationTransformer(nullptr, session, *types);
                TExprNode::TPtr output;
                UNIT_ASSERT_VALUES_EQUAL_C(transformer->Transform(create, output, ctx), IGraphTransformer::TStatus::Ok,
                    ctx.IssueManager.GetIssues().ToString());
                const auto& tableDescription = session->Tables().GetTable("kikimr", "/Root/Generated");
                UNIT_ASSERT(tableDescription.DefaultExpressionLambdas.empty());
                metadata = tableDescription.Metadata;
            }

            // Metadata remains useful without keeping any validation AST alive.
            const auto& generated = metadata->Columns.at("g").DefaultExpression;
            UNIT_ASSERT(generated);
            UNIT_ASSERT_VALUES_EQUAL(generated->ExprText, "k + 1");
            UNIT_ASSERT_VALUES_EQUAL(generated->Stored, Stored);
            UNIT_ASSERT_VALUES_EQUAL(generated->Dependencies.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(generated->Dependencies.front(), "k");
            session.Reset();
            metadata.Reset();
        }
    }

    Y_UNIT_TEST(LegacySyntaxVersionIsNormalized) {
        NYql::NProto::TTranslationSettings serializedSettings;
        serializedSettings.SetSyntaxVersion(0);

        NSQLTranslation::TTranslationSettings settings;
        NSQLTranslation::Deserialize(serializedSettings, settings);

        UNIT_ASSERT_VALUES_EQUAL(settings.SyntaxVersion, 1);
    }

    Y_UNIT_TEST(SystemColumnsMatchCoreScheme) {
        const auto& schemeColumns = NKikimr::GetSystemColumns();
        const auto& kikimrColumns = KikimrSystemColumns();

        UNIT_ASSERT_VALUES_EQUAL(kikimrColumns.size(), schemeColumns.size());
        for (const auto& [name, schemeColumn] : schemeColumns) {
            const auto* kikimrType = kikimrColumns.FindPtr(name);
            UNIT_ASSERT_C(kikimrType, "Missing KQP system column: " << name);
            UNIT_ASSERT_VALUES_EQUAL(*kikimrType, NKikimr::NUdf::GetDataSlot(schemeColumn.TypeId));
        }

        const auto* partitionColumn = schemeColumns.FindPtr(NKikimr::YqlPartitionColumnName);
        UNIT_ASSERT(partitionColumn);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(partitionColumn->ColumnId),
            static_cast<ui32>(NKikimr::TKeyDesc::EColumnIdDataShard));
    }

    Y_UNIT_TEST(TestFillAuthPropertiesNone) {
        THashMap<TString, TString> properties;
        NKikimrSchemeOp::TAuth auth;
        auth.MutableNone();
        TExternalSourceAuth source(auth);
        properties = source.BuildAuthProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 1);
        auto it = properties.find("authMethod");
        UNIT_ASSERT(it != properties.end());
        UNIT_ASSERT_VALUES_EQUAL(it->second, "NONE");
    }

    Y_UNIT_TEST(TestFillAuthPropertiesServiceAccount) {
        THashMap<TString, TString> properties;
        NKikimrSchemeOp::TAuth auth;
        auto* sa = auth.MutableServiceAccount();
        sa->SetId("saId");
        sa->SetSecretName("secretName");
        TExternalSourceAuth source(auth);
        source.InitSecretValues({"saSignature"});
        properties = source.BuildAuthProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 4);
        {
            auto it = properties.find("authMethod");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "SERVICE_ACCOUNT");
        }
        {
            auto it = properties.find("serviceAccountId");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "saId");
        }
        {
            auto it = properties.find("serviceAccountIdSignature");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "saSignature");
        }
        {
            auto it = properties.find("serviceAccountIdSignatureReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "secretName");
        }
    }

    Y_UNIT_TEST(TestFillAuthPropertiesBasic) {
        THashMap<TString, TString> properties;
        NKikimrSchemeOp::TAuth auth;
        auto* basic = auth.MutableBasic();
        basic->SetLogin("login");
        basic->SetPasswordSecretName("passwordSecretName");
        TExternalSourceAuth source(auth);
        source.InitSecretValues({"password"});
        properties = source.BuildAuthProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 4);
        {
            auto it = properties.find("authMethod");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "BASIC");
        }
        {
            auto it = properties.find("login");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "login");
        }
        {
            auto it = properties.find("password");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "password");
        }
        {
            auto it = properties.find("passwordReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "passwordSecretName");
        }
    }

    Y_UNIT_TEST(TestFillAuthPropertiesMdbBasic) {
        THashMap<TString, TString> properties;
        NKikimrSchemeOp::TAuth auth;
        auto* mdb = auth.MutableMdbBasic();
        mdb->SetServiceAccountId("saId");
        mdb->SetServiceAccountSecretName("secretName");
        mdb->SetLogin("login");
        mdb->SetPasswordSecretName("passwordSecretName");
        TExternalSourceAuth source(auth);
        source.InitSecretValues({"saSignature", "password"});
        properties = source.BuildAuthProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 7);
        {
            auto it = properties.find("authMethod");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "MDB_BASIC");
        }
        {
            auto it = properties.find("login");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "login");
        }
        {
            auto it = properties.find("password");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "password");
        }
        {
            auto it = properties.find("passwordReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "passwordSecretName");
        }
        {
            auto it = properties.find("serviceAccountId");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "saId");
        }
        {
            auto it = properties.find("serviceAccountIdSignature");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "saSignature");
        }
        {
            auto it = properties.find("serviceAccountIdSignatureReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "secretName");
        }
    }

    Y_UNIT_TEST(TestFillAuthPropertiesAws) {
        THashMap<TString, TString> properties;
        NKikimrSchemeOp::TAuth auth;
        auto* aws = auth.MutableAws();
        aws->SetAwsAccessKeyIdSecretName("accessIdName");
        aws->SetAwsSecretAccessKeySecretName("accessSecretName");
        aws->SetAwsRegion("region");
        TExternalSourceAuth source(auth);
        source.InitSecretValues({"accessId", "accessSecret"});
        properties = source.BuildAuthProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 6);
        {
            auto it = properties.find("authMethod");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "AWS");
        }
        {
            auto it = properties.find("awsAccessKeyId");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "accessId");
        }
        {
            auto it = properties.find("awsSecretAccessKey");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "accessSecret");
        }
        {
            auto it = properties.find("awsAccessKeyIdReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "accessIdName");
        }
        {
            auto it = properties.find("awsSecretAccessKeyReference");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "accessSecretName");
        }
        {
            auto it = properties.find("awsRegion");
            UNIT_ASSERT(it != properties.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, "region");
        }
    }

    // test the YQL pipeline from the moment of the alter table AST node creation to the TKiAlterTable TExprNode
    Y_UNIT_TEST(AlterTableAddIndexWithTableSettings) {
        NYql::TIssues issues;
        auto parserContext = CreateDefaultParserContext(issues);

        TAlterTableParameters params;
        {
            NSQLTranslationV1::TIndexDescription indexDescription(TIdentifier(parserContext.Pos(), "index"));
            indexDescription.TableSettings.MinPartitions = new TLiteralNumberNode<i32>(parserContext.Pos(), "Int32", "12345");
            indexDescription.TableSettings.MaxPartitions = new TLiteralNumberNode<i32>(parserContext.Pos(), "Int32", "54321");
            params.AddIndexes.emplace_back(std::move(indexDescription));
        }

        TString tableName = "table";
        auto* alterTableAst = CreateAlterTable(parserContext, tableName, params);

        TString tableSettingsAst;
        Find(alterTableAst, [&tableSettingsAst](const TAstNode* node) {
            if (node->IsList()
                && node->GetChildrenCount() == 2
                && node->GetChild(0)->ToString() == "'tableSettings"
            ) {
                tableSettingsAst = node->GetChild(1)->ToString();
                return true;
            }
            return false;
        });
        UNIT_ASSERT_STRINGS_EQUAL_C(
            tableSettingsAst, R"('('('minPartitions (Int32 '"12345")) '('maxPartitions (Int32 '"54321"))))",
            alterTableAst->ToString()
        );

        TExprContext exprContext;
        TExprNode::TPtr alterTableExpr;
        UNIT_ASSERT_C(CompileExpr(*alterTableAst, alterTableExpr, exprContext, nullptr, nullptr),
            exprContext.IssueManager.GetIssues().ToString()
        );

        UNIT_ASSERT_GT_C(alterTableExpr->ChildrenSize(), 4, alterTableExpr->Dump());
        const auto* writeSettingsNode = alterTableExpr->Child(4);
        std::optional<NCommon::TWriteTableSettings> writeSettings;
        try {
            writeSettings = NCommon::ParseWriteTableSettings(NNodes::TExprList(writeSettingsNode), exprContext);
        } catch (...) {
            UNIT_FAIL(CurrentExceptionMessage());
        }

        TKikimrKey key(exprContext);
        UNIT_ASSERT_C(key.Extract(*alterTableExpr->Child(2)), alterTableExpr->Child(2)->Dump());
        UNIT_ASSERT_STRINGS_EQUAL(key.GetTablePath(), tableName);
        UNIT_ASSERT(writeSettings->AlterActions);
        UNIT_ASSERT(!writeSettings->AlterActions.Cast().Empty());

        auto alterActions = TExprNode::TPtr(writeSettings->AlterActions.MutableRaw());
        TString tableSettingsExpr;
        VisitExpr(alterActions, [&](const TExprNode::TPtr& node) {
            if (node->IsList()
                && node->ChildrenSize() == 2
                && node->Child(0)->IsAtom("tableSettings")
            ) {
                tableSettingsExpr = NCommon::SerializeExpr(exprContext, *node->Child(1));
                return false;
            }
            return true;
        });
        UNIT_ASSERT_STRING_CONTAINS_C(
            tableSettingsExpr, R"('('('minPartitions (Int32 '"12345")) '('maxPartitions (Int32 '"54321"))))",
            NCommon::SerializeExpr(exprContext, *alterActions)
        );

        // the main result of the test is the TKiAlterTable TExprNode built from the initial alter table AST node
        UNIT_ASSERT_C(NNodes::Build<NNodes::TKiAlterTable>(exprContext, alterTableExpr->Pos())
            .World(alterTableExpr->Child(0))
            .DataSink(alterTableExpr->Child(1))
            .Table().Build(key.GetTablePath())
            .Actions(writeSettings->AlterActions.Cast())
            .TableType().Build("table")
            .Done()
            .Ptr(),
            alterTableExpr->Dump()
        );
    }
}

} // namespace NYql
