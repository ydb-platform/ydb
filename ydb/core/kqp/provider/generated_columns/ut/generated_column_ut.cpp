#include <ydb/core/kqp/provider/generated_columns/column_expression_impl.h>
#include <ydb/core/kqp/provider/generated_columns/default_column.h>
#include <ydb/core/kqp/provider/generated_columns/generated_column.h>
#include <ydb/core/kqp/provider/generated_columns/generated_column_constraint.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <util/string/builder.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NYql {
namespace {

// Validates expressions against a two-column schema without starting KQP.
struct TFixture : NUnitTest::TBaseFixture {
    TExprContext Ctx;
    TTypeAnnotationContext Types;
    TColumnExpressionSql Sql;
    const TDataExprType* IntType = Ctx.MakeType<TDataExprType>(EDataSlot::Int32);
    const TStructExprType* Row = Ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
        Ctx.MakeType<TItemExprType>("lhs", IntType), Ctx.MakeType<TItemExprType>("rhs", IntType)});
    const THashSet<TString> Generated = {"first", "second"};
    TGeneratedColumnValidation Validation{*Row, Generated, Types, nullptr, false};

    TFixture() {
        Sql.Settings.DefaultCluster = "/Root";
        Sql.Settings.ClusterMapping["/Root"] = "kikimr";
    }
};

} // namespace

Y_UNIT_TEST_SUITE(GeneratedColumnConstraint) {
    Y_UNIT_TEST(AnnotatedConstraintsKeepOrderedAndEmptyDependencies) {
        TExprContext ctx;
        const TPositionHandle pos;
        const auto parsed = ctx.NewList(pos, {ctx.NewAtom(pos, ""), ctx.NewAtom(pos, "a + b"), ctx.NewAtom(pos, "stored")});
        const TGeneratedColumnConstraint generated(*parsed);
        UNIT_ASSERT(generated.HasParsedExpression());
        UNIT_ASSERT(!generated.HasDependencies());
        UNIT_ASSERT(!generated.HasProgram());
        for (const auto& names : {TVector<TString>{}, TVector<TString>{"b", "a"}}) {
            const auto annotated = generated.WithDependenciesAndProgram(pos, names, "compiled program", ctx);
            const TGeneratedColumnConstraint stored(*annotated);
            UNIT_ASSERT(stored.HasDependencies());
            UNIT_ASSERT(stored.HasProgram());
            UNIT_ASSERT_VALUES_EQUAL(stored.Program(), "compiled program");
            UNIT_ASSERT_VALUES_EQUAL(stored.Expression(), "a + b");
            TVector<TString> actual;
            for (const auto& dependency : stored.Dependencies()) {
                actual.emplace_back(dependency->Content());
            }
            UNIT_ASSERT_VALUES_EQUAL(actual, names);
            const auto repeated = stored.WithDependenciesAndProgram(pos, names, stored.Program(), ctx);
            const TExprNode* firstTree = annotated.Get();
            const TExprNode* repeatedTree = repeated.Get();
            UNIT_ASSERT(CompareExprTrees(firstTree, repeatedTree));
            const auto virtualValue = generated.WithDependencies(pos, names, ctx);
            UNIT_ASSERT(TGeneratedColumnConstraint(*virtualValue).HasDependencies());
            UNIT_ASSERT(!TGeneratedColumnConstraint(*virtualValue).HasProgram());
        }
    }

    Y_UNIT_TEST(MalformedDependenciesAndProgramsAreRejected) {
        TExprContext ctx;
        const TPositionHandle pos;
        const auto parsed = ctx.NewList(pos, {ctx.NewAtom(pos, ""), ctx.NewAtom(pos, "1"), ctx.NewAtom(pos, "stored")});
        auto children = parsed->ChildrenList();
        children.push_back(ctx.NewAtom(pos, "not a dependency list"));
        const auto malformedDependencies = ctx.NewList(pos, TExprNode::TListType(children));
        UNIT_ASSERT(!TGeneratedColumnConstraint(*malformedDependencies).HasDependencies());
        children.back() = ctx.NewList(pos, {});
        children.push_back(ctx.NewList(pos, {}));
        const auto malformedProgram = ctx.NewList(pos, TExprNode::TListType(children));
        UNIT_ASSERT(TGeneratedColumnConstraint(*malformedProgram).HasDependencies());
        UNIT_ASSERT(!TGeneratedColumnConstraint(*malformedProgram).HasProgram());
        children.back() = ctx.NewAtom(pos, "");
        const auto missingProgram = ctx.NewList(pos, TExprNode::TListType(children));
        UNIT_ASSERT(!TGeneratedColumnConstraint(*missingProgram).HasProgram());
    }
}

Y_UNIT_TEST_SUITE(GeneratedColumnCompiler) {
    Y_UNIT_TEST_F(ValidatesDefinitionsIndependentlyAndReturnsDependenciesInColumnOrder, TFixture) {
        const TVector<TGeneratedColumnDefinition> columns = {{"first", "lhs + 1", IntType}, {"second", "rhs + 2 -- comment", IntType}};
        const auto result = CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/true, &Validation);
        UNIT_ASSERT_C(result, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result->at(0).Dependencies, TVector<TString>{"lhs"});
        UNIT_ASSERT_VALUES_EQUAL(result->at(1).Dependencies, TVector<TString>{"rhs"});
        UNIT_ASSERT(IsSameAnnotation(*result->at(0).Lambda->GetTypeAnn(), *IntType));
    }

    Y_UNIT_TEST_F(OwnsTypesImportedFromAnIndependentSchema, TFixture) {
        TMaybe<TCompiledGeneratedColumn> checked;
        {
            TExprContext schema;
            const auto* field = schema.MakeType<TOptionalExprType>(schema.MakeType<TDataExprType>(EDataSlot::Int32));
            const auto* row = schema.MakeType<TStructExprType>(TVector<const TItemExprType*>{schema.MakeType<TItemExprType>("lhs", field)});
            TGeneratedColumnValidation validation{*row, Generated, Types, nullptr, false};
            checked = ValidateGeneratedColumn({"g", "lhs", field}, Sql, validation, Ctx);
            UNIT_ASSERT_C(checked, Ctx.IssueManager.GetIssues().ToString());
        }
        const auto* field = Ctx.MakeType<TOptionalExprType>(IntType);
        const auto* row = Ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{Ctx.MakeType<TItemExprType>("lhs", field)});
        UNIT_ASSERT(checked->Lambda->Head().Head().GetTypeAnn().Get() == row);
        UNIT_ASSERT(checked->Lambda->GetTypeAnn().Get() == field);
        UNIT_ASSERT(ValidateGeneratedColumn({"g", "1", IntType}, Sql, Validation, Ctx));
    }

    Y_UNIT_TEST_F(PreservesOuterCompilationStateOnSuccessAndError, TFixture) {
        Ctx.Step.Done(TExprStep::ExpandApplyForLambdas);
        Ctx.RepeatTransformCounter = 17;
        Types.ExpectedTypes[10000] = IntType;
        Types.ExpectedColumnOrders[10000];
        const auto checkState = [&] {
            UNIT_ASSERT(Types.ExpectedTypes.at(10000) == IntType);
            UNIT_ASSERT(Types.ExpectedColumnOrders.contains(10000));
            for (int i = 0; i < TExprStep::LastLevel; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(Ctx.Step.IsDone(static_cast<TExprStep::ELevel>(i)), i == TExprStep::ExpandApplyForLambdas);
            }
            UNIT_ASSERT_VALUES_EQUAL(Ctx.RepeatTransformCounter, 17u);
        };
        UNIT_ASSERT_C(ValidateGeneratedColumn({"g", "(($x) -> { RETURN $x + 1; })(lhs)"}, Sql, Validation, Ctx),
            Ctx.IssueManager.GetIssues().ToString());
        checkState();
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "ListLength(lhs)"}, Sql, Validation, Ctx));
        checkState();
    }

    Y_UNIT_TEST_F(MissingUdfServicesProduceAColumnIssueEvenInsideTypeOf, TFixture) {
        Validation.DisablePgCompatibility = true;
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "FormatType(TypeOf(String::AsciiToUpper(CAST(lhs AS String))))"},
            Sql, Validation, Ctx));
        const auto issues = Ctx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "Validating generated column g");
        UNIT_ASSERT_STRING_CONTAINS(issues, "UDF resolver and user data storage");
    }

    Y_UNIT_TEST_F(LambdaExpansionUsesTheColumnTransformBudget, TFixture) {
        Ctx.RepeatTransformLimit = 1;
        Ctx.RepeatTransformCounter = 17;
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "(($x) -> { RETURN $x; })(lhs)"}, Sql, Validation, Ctx));
        const auto issues = Ctx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "Validating generated column g");
        UNIT_ASSERT_STRING_CONTAINS(issues, "too much iterations");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Expanding lambdas in the generated expression");
        UNIT_ASSERT_VALUES_EQUAL(Ctx.RepeatTransformCounter, 17u);
    }

    Y_UNIT_TEST_F(MissingFileStorageProducesAColumnIssueInsideTypeOf, TFixture) {
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "FormatType(TypeOf(FileContent('input')))"}, Sql, Validation, Ctx));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "user data storage");
    }

    Y_UNIT_TEST_F(ValidationRequiresRowSchema, TFixture) {
        const TVector<TGeneratedColumnDefinition> columns = {{"g", "lhs + 1"}};
        UNIT_ASSERT(!CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/true));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "row schema is required");
    }

    Y_UNIT_TEST_F(ValidatesEachExpressionBeforeReturningResults, TFixture) {
        const TVector<TGeneratedColumnDefinition> columns = {{"first", "lhs + 1"}, {"second", "RandomNumber(rhs)"}};
        UNIT_ASSERT(!CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/true, &Validation));
        const auto issues = Ctx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "Generated column second");
        UNIT_ASSERT_STRING_CONTAINS(issues, "RandomNumber");
    }

    Y_UNIT_TEST_F(SharedSortChecksBothCardinalityAndElementUses, TFixture) {
        const auto result = ValidateGeneratedColumn({"g", R"(
            (($sorted) -> (AsTuple(ListLength($sorted), ListHead($sorted))))(
                ListSort(AsList(lhs, rhs), ($x) -> ($x % 2)))
        )"}, Sql, Validation, Ctx);
        UNIT_ASSERT(!result);
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "unspecified tie order");
    }

    Y_UNIT_TEST_F(MalformedForbiddenCallPreservesSyntaxError, TFixture) {
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "AssumeStrict(lhs) +"}, Sql, Validation, Ctx));
        const auto issues = Ctx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "extraneous input");
        UNIT_ASSERT_STRING_CONTAINS(issues, "does not support explicit AssumeStrict");
    }

    Y_UNIT_TEST_F(StandaloneSourceChecksPreserveRawPositions, TFixture) {
        const TVector<std::pair<bool, TString>> expressions = {
            {false, " /* leading comment */ AssumeStrict(lhs)"},
            {false, "/* leading */ YQL::`AssumeStrict`(lhs)"},
            {true, " -- leading comment\n /* next line */ YQL::\"AssumeStrict\"(lhs)"},
        };
        for (const auto& [ansi, expression] : expressions) {
            auto offset = expression.find("AssumeStrict");
            if (expression[offset - 1] == '`' || expression[offset - 1] == '"') {
                --offset;
            }
            ui32 row = 1;
            ui32 column = 1;
            for (size_t i = 0; i < offset; ++i) {
                if (expression[i] == '\n') {
                    ++row;
                    column = 1;
                } else {
                    ++column;
                }
            }
            // Exercise the standalone token reuse and the ordinary raw-lexer path.
            for (bool standalone : {false, true}) {
                TExprContext ctx;
                auto sql = Sql;
                sql.Settings.AnsiLexer = ansi;
                sql.CheckStandaloneGeneratedExpression = standalone;
                UNIT_ASSERT(!ValidateGeneratedColumn({"g", expression}, sql, Validation, ctx));
                const auto issues = ctx.IssueManager.GetIssues();
                TVector<const TIssue*> pending;
                for (const auto& issue : issues) {
                    pending.push_back(&issue);
                }
                bool found = false;
                for (size_t i = 0; i < pending.size(); ++i) {
                    const auto& issue = *pending[i];
                    if (issue.GetMessage().Contains("does not support explicit AssumeStrict")) {
                        UNIT_ASSERT_VALUES_EQUAL(issue.Position.Row, row);
                        UNIT_ASSERT_VALUES_EQUAL(issue.Position.Column, column);
                        found = true;
                    }
                    for (const auto& child : issue.GetSubIssues()) {
                        pending.push_back(child.Get());
                    }
                }
                UNIT_ASSERT_C(found, issues.ToString());
            }
        }
    }

    Y_UNIT_TEST_F(StandaloneInputMustBeOneExpression, TFixture) {
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "lhs)"}, Sql, Validation, Ctx));
        const auto issues = Ctx.IssueManager.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, "Validating generated column g");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Unexpected closing parenthesis");
    }

    Y_UNIT_TEST_F(ChecksDeclaredColumnTypeWhenProvided, TFixture) {
        const auto* stringType = Ctx.MakeType<TDataExprType>(EDataSlot::String);
        UNIT_ASSERT(!ValidateGeneratedColumn({"g", "lhs", stringType}, Sql, Validation, Ctx));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "type mismatch");
    }

    Y_UNIT_TEST_F(ImplicitWideningPreservesTheOriginalProjection, TFixture) {
        const auto* longType = Ctx.MakeType<TDataExprType>(EDataSlot::Int64);
        const auto checked = ValidateGeneratedColumn({"g", "lhs", longType}, Sql, Validation, Ctx);
        UNIT_ASSERT_C(checked, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(checked->Lambda->Tail().IsCallable("Member"));
        UNIT_ASSERT(checked->Lambda->GetTypeAnn().Get() == IntType);
    }

    Y_UNIT_TEST_F(IdentityTopSortAcceptsNullableUtf8Items, TFixture) {
        const auto checked = ValidateGeneratedColumn({"g", R"(
            ListTopSort(AsList(Just('a'u), IF(lhs == rhs, Just('b'u), Nothing(OptionalType(Utf8)))), 1ul)
        )"}, Sql, Validation, Ctx);
        UNIT_ASSERT_C(checked, Ctx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST_F(StoredExpressionsSkipValidationAndKeepProjectionOrder, TFixture) {
        const TVector<TGeneratedColumnDefinition> columns = {{"first", "YQL::AssumeStrict(lhs)"}, {"second", "rhs -- comment"}};
        UNIT_ASSERT(!CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/true, &Validation));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "does not support explicit AssumeStrict");

        TExprContext runtime;
        const auto stored = CompileGeneratedColumns(columns, Sql, runtime, /*validate=*/false);
        UNIT_ASSERT_C(stored, runtime.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(stored->size(), 2);
        UNIT_ASSERT(stored->at(0).Lambda->Tail().IsCallable("AssumeStrict"));
        UNIT_ASSERT(stored->at(1).Lambda->Tail().IsCallable("Member"));
        UNIT_ASSERT_VALUES_EQUAL(stored->at(1).Lambda->Tail().Tail().Content(), "rhs");
    }

    Y_UNIT_TEST_F(SingleTupleExpressionRemainsOneProjection, TFixture) {
        const TVector<TGeneratedColumnDefinition> columns = {{"g", "AsTuple(lhs, rhs) -- comment"}};
        const auto checked = CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/true, &Validation);
        UNIT_ASSERT_C(checked, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(checked->front().Lambda->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Tuple);
        const auto stored = CompileGeneratedColumns(columns, Sql, Ctx, /*validate=*/false);
        UNIT_ASSERT_C(stored, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(stored->size(), 1);
        UNIT_ASSERT(stored->front().Lambda->Tail().IsList());
        UNIT_ASSERT_VALUES_EQUAL(stored->front().Lambda->Tail().ChildrenSize(), 2);
    }

    Y_UNIT_TEST_F(DefaultRandomKeepsRowDependencyAfterTypeAnnotation, TFixture) {
        const TVector<TString> expressions = {"Random(TableRow())"};
        const TVector<TString> names = {"r"};
        auto stored = CompileStoredDefaultExprs(expressions, 1, names, Ctx, Sql);
        UNIT_ASSERT_C(stored, Ctx.IssueManager.GetIssues().ToString());
        auto& lambda = stored->front();
        const auto* emptyRow = Ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{});
        UNIT_ASSERT(UpdateLambdaAllArgumentsTypes(lambda, {emptyRow}, Ctx));
        UNIT_ASSERT_C(InstantAnnotateTypes(lambda, Ctx, false, Types), Ctx.IssueManager.GetIssues().ToString());

        UNIT_ASSERT(lambda->Tail().IsCallable("Random"));
        const auto& dependency = lambda->Tail().Head();
        UNIT_ASSERT(dependency.IsCallable("DependsOn"));
        UNIT_ASSERT(&dependency.Head() == &lambda->Head().Head());
    }

    Y_UNIT_TEST_F(DefaultRowOnlyInDependencyArguments, TFixture) {
        const TVector<TString> valid = {
            "Random(TableRow())", "RandomNumber(AsTuple(1, 2), TableRow())",
            "RandomUuid(JoinTableRow())", "CurrentUtcDate(TableRow())",
            "CurrentTzTimestamp('UTC', TableRow())", "RandomNumber(1)", "42"};
        const TVector<TString> names = {"r", "n", "u", "d", "t", "shared", "literal"};
        for (size_t i = 0; i < valid.size(); ++i) {
            UNIT_ASSERT_C(CompileDefaultExpr(valid[i], 1, names[i], Ctx, Sql),
                          valid[i] << ": " << Ctx.IssueManager.GetIssues().ToString());
        }
        UNIT_ASSERT_C(CompileStoredDefaultExprs(valid, 1, names, Ctx, Sql), Ctx.IssueManager.GetIssues().ToString());

        for (const TString& expr : TVector<TString>{
                 "TableRow()", "Just(JoinTableRow())", "CurrentTzDate(TableRow())",
                 "Random(TableRow().key)", "RandomNumber(JoinTableRow().key)",
                 "RandomNumber(AsTuple(TableRow(), 1))", "Random(Just(TableRow()))",
                 "Random(TypeOf(TableRow()))", "Random(RandomNumber(TableRow()))",
                 "CurrentTzDate('UTC', TableRow().key)",
                 "AsTuple(Random(TableRow()), TableRow())", "YQL::DependsOn(TableRow())"}) {
            TExprContext ddl;
            UNIT_ASSERT_C(!CompileDefaultExpr(expr, 1, "v", ddl, Sql), expr);
            UNIT_ASSERT_STRING_CONTAINS_C(ddl.IssueManager.GetIssues().ToString(), "only as a dependency", expr);

            TExprContext write;
            const TVector<TString> batch = {"Random(TableRow())", expr};
            const TVector<TString> columns = {"ok", "v"};
            UNIT_ASSERT_C(!CompileStoredDefaultExprs(batch, 1, columns, write, Sql), expr);
            UNIT_ASSERT_STRING_CONTAINS_C(write.IssueManager.GetIssues().ToString(), "only as a dependency", expr);
        }
    }

    Y_UNIT_TEST_F(DefaultRowWithSystemColumnPrefixes, TFixture) {
        Sql.Settings.ExtraSystemColumnPrefixes = {"__ydb_row_id", "__ydb_offset"};
        const TVector<TString> expressions = {"Random(TableRow())", "RandomNumber(JoinTableRow())"};
        const TVector<TString> names = {"r", "n"};
        UNIT_ASSERT_C(CompileStoredDefaultExprs(expressions, 1, names, Ctx, Sql), Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(CompileDefaultExpr(expressions[0], 1, "r", Ctx, Sql));
        UNIT_ASSERT(!CompileDefaultExpr("Random(TableRow().key)", 1, "r", Ctx, Sql));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "only as a dependency");
    }

    Y_UNIT_TEST_F(DefaultDefinitionRequiresOneExpression, TFixture) {
        const TVector<TString> invalid = {
            "1;", "1, 2", "1 AS value", "1 FROM (SELECT 1 AS n) AS source", "1)", "1 UNION ALL SELECT 2", "1 /* unclosed comment",
        };
        for (const auto& expression : invalid) {
            TExprContext ctx;
            const auto lambda = CompileDefaultExpr(expression, 1, "score", ctx, Sql);
            UNIT_ASSERT_C(!lambda, expression);
            UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "DEFAULT expression of column score");
        }

        const TVector<TString> valid = {"(1, 2)", "1 -- comment", "'text; still a string'", "(($x) -> { RETURN $x + 1; })(2)"};
        for (const auto& expression : valid) {
            TExprContext ctx;
            const auto lambda = CompileDefaultExpr(expression, 1, "score", ctx, Sql);
            UNIT_ASSERT_C(lambda, ctx.IssueManager.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_F(DefaultDefinitionRespectsAnsiLexer, TFixture) {
        Sql.Settings.AnsiLexer = true;
        const auto lambda = CompileDefaultExpr("/* α /* nested */ comment */ 'it''s a string;' -- comment", 1, "score", Ctx, Sql);
        UNIT_ASSERT_C(lambda, Ctx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST_F(DeadlineStopsNextSqlPhase, TFixture) {
        const TString malformed = "AssumeStrict(lhs) +";
        const TString undefined = "$undefined";
        const TString subject = "DEFAULT expression";
        const struct {
            const TString& Expression;
            NColumnExpression::TExpressionCompileMode Mode;
            ui32 ExpireOnCheck;
            TStringBuf Issue;
        } cases[] = {
            // Before parsing the standalone expression.
            {malformed, NColumnExpression::TGeneratedExpression{malformed}, 3, "mismatched input '<EOF>'"},
            {malformed, NColumnExpression::TDefaultExpression{subject}, 4, "mismatched input '<EOF>'"},
            // Before translating the parsed expression to an AST.
            {undefined, NColumnExpression::TDefaultExpression{subject}, 6, "Unknown name: $undefined"},
        };
        Sql.CheckStandaloneGeneratedExpression = true;
        for (const auto& test : cases) {
            const TString query = TStringBuilder() << "SELECT " << test.Expression;
            TExprContext baseline;
            UNIT_ASSERT(!NColumnExpression::CompileSqlV1(query, baseline, Sql, test.Mode));
            UNIT_ASSERT_STRING_CONTAINS(baseline.IssueManager.GetIssues().ToString(), test.Issue);

            auto sql = Sql;
            ui32 checks = 0;
            sql.DeadlineExpired = [&] { return ++checks >= test.ExpireOnCheck; };
            TExprContext expired;
            UNIT_ASSERT(!NColumnExpression::CompileSqlV1(query, expired, sql, test.Mode));
            const auto issues = expired.IssueManager.GetIssues();
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        }
    }

    Y_UNIT_TEST_F(DefaultDefinitionRejectsOutOfRowDependencies, TFixture) {
        Sql.Settings.LangVer = MakeLangVersion(2025, 4);
        const TVector<std::pair<TString, TStringBuf>> invalid = {
            {"(SELECT 1ul)", "uses a subquery"},
            {"CurrentLanguageVersion() || CAST(RandomNumber(1) * 0ul AS String)", "uses CurrentLanguageVersion"},
        };
        for (const auto& [expression, issue] : invalid) {
            TExprContext ctx;
            UNIT_ASSERT(!CompileDefaultExpr(expression, 1, "score", ctx, Sql));
            UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), issue);
        }
    }

    Y_UNIT_TEST_F(DefaultDefinitionValidatesTargetType, TFixture) {
        const auto* optionalInt = Ctx.MakeType<TOptionalExprType>(IntType);
        UNIT_ASSERT_C(ValidateDefaultColumnDefinition("CAST(1 AS Int16)", 1, "score", *optionalInt, Ctx, Sql, Types, false),
            Ctx.IssueManager.GetIssues().ToString());

        UNIT_ASSERT(!ValidateDefaultColumnDefinition("IF(1 = 2, 1, NULL)", 1, "score", *IntType, Ctx, Sql, Types, false));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "expression can evaluate to NULL");
    }

    Y_UNIT_TEST_F(DefaultDefinitionsUseIndependentTransformState, TFixture) {
        const auto* uintType = Ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        const auto* optionalUint = Ctx.MakeType<TOptionalExprType>(uintType);
        UNIT_ASSERT_C(ValidateDefaultColumnDefinition("RandomNumber(1)", 1, "first", *optionalUint, Ctx, Sql, Types, false),
            Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_C(ValidateDefaultColumnDefinition("(($x?) -> (COALESCE($x, RandomNumber(1))))()", 1, "second",
            *optionalUint, Ctx, Sql, Types, false), Ctx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST_F(DefaultDefinitionRejectsInvalidImplicitConversion, TFixture) {
        const auto* timestamp = Ctx.MakeType<TDataExprType>(EDataSlot::Timestamp);
        UNIT_ASSERT(!ValidateDefaultColumnDefinition("RandomNumber(1)", 1, "ts", *timestamp, Ctx, Sql, Types, false));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "Unsafe timestamp cast restricted from SQL v1");
    }

    Y_UNIT_TEST_F(RejectsOversizedTranslatedAstBeforeAllocatingGraph, TFixture) {
        Ctx.NodesAllocationLimit = 10;
        Sql.EnforceMemoryBudget = true;

        UNIT_ASSERT(!CompileDefaultExpr("RandomNumber(1)", 1, "value", Ctx, Sql));
        UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "Too many translated AST nodes, allowed: 10");
        UNIT_ASSERT(Ctx.ExprNodes.empty());
    }

    Y_UNIT_TEST_F(StoredDefaultRequiresOneOuterProjection, TFixture) {
        const TVector<TString> names = {"score"};
        const TVector<TString> tuple = {"AsTuple(1, 2)"};
        const auto stored = CompileStoredDefaultExprs(tuple, 1, names, Ctx, Sql);
        UNIT_ASSERT_C(stored, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(stored->size(), 1);
        UNIT_ASSERT(stored->front()->Tail().IsList());
        UNIT_ASSERT_VALUES_EQUAL(stored->front()->Tail().ChildrenSize(), 2);

        for (const TString& body : {TString("1, 2"), TString("*")}) {
            TExprContext ctx;
            const TVector<TString> expressions = {body};
            UNIT_ASSERT_C(!CompileStoredDefaultExprs(expressions, 1, names, ctx, Sql), body);
            UNIT_ASSERT_STRING_CONTAINS_C(ctx.IssueManager.GetIssues().ToString(),
                "DEFAULT expression of column score must have exactly one scalar projection", body);
        }
    }
}

} // namespace NYql
