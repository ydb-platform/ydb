#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_context.h>
#include <ydb/core/kqp/opt/rbo/kqp_expression.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/public/udf/udf_types.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {

namespace {

// Columns a, b, c and the struct column s get IDs 0 to 3. ID 4 is the binding of
// subquery1, an IN subquery over a.
class TPrinterTestContext {
public:
    TPrinterTestContext() {
        TUnorderedIUs live;
        for (const auto* name : {"a", "b", "c", "s"}) {
            live.Add(Props.InfoUnitRegistry.Add(TInfoUnit(name)));
        }
        const auto subquery = Props.InfoUnitRegistry.AddGenerated("subquery");
        live.Add(subquery);
        TOrderedIUs<> tuple;
        tuple.Append(0);
        Props.Subplans.Add(subquery, MakeIntrusive<TOpEmptySource>(Pos), ESubplanType::IN_SUBPLAN, std::move(tuple),
            Props.InfoUnitRegistry.Add(TInfoUnit("result")));
        Props.InfoUnitRegistry.FinalizeDisplayNames(live);
    }

    // The body is an s-expression over the row argument `row`.
    TString Print(TStringBuf body) {
        const TString program = TStringBuilder() << "(\n(return (lambda '(row) " << body << "))\n)";
        const auto ast = ParseAst(program);
        UNIT_ASSERT_C(ast.IsOk(), program);
        TExprNode::TPtr lambda;
        UNIT_ASSERT_C(CompileExpr(*ast.Root, lambda, Ctx, nullptr, nullptr), program);
        return Print(lambda);
    }

    TString Print(TExprNode::TPtr lambda) {
        return TExpression(std::move(lambda), &Ctx, &Props).ToExplainString(Props.InfoUnitRegistry);
    }

    // The column `id` added to itself `depth` times. As a tree it has 2^depth leaves.
    TExprNode::TPtr SharedSum(const TExprNode::TPtr& row, TStringBuf id, int depth) {
        auto node = Ctx.NewCallable(Pos, "Member", {row, Ctx.NewAtom(Pos, id)});
        for (int i = 0; i < depth; ++i) {
            node = Ctx.NewCallable(Pos, "+", {node, node});
        }
        return node;
    }

    TExprNode::TPtr Lambda(const TExprNode::TPtr& row, TExprNode::TPtr body) {
        return Ctx.NewLambda(Pos, Ctx.NewArguments(Pos, {row}), std::move(body));
    }

    TExprNode::TPtr OptionalColumn(const TExprNode::TPtr& row, TStringBuf id) {
        auto column = Ctx.NewCallable(Pos, "Member", {row, Ctx.NewAtom(Pos, id)});
        column->SetTypeAnn(Ctx.MakeType<TOptionalExprType>(Ctx.MakeType<TDataExprType>(EDataSlot::Int32)));
        return column;
    }

    const TPositionHandle Pos;
    TExprContext Ctx;
    TPlanProps Props;
};

void AssertPrinted(std::initializer_list<std::pair<TStringBuf, TStringBuf>> cases) {
    TPrinterTestContext context;
    for (const auto& [body, expected] : cases) {
        UNIT_ASSERT_VALUES_EQUAL_C(context.Print(body), TString(expected), body);
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpRboExpressionPrinter) {
    Y_UNIT_TEST(Columns) {
        AssertPrinted({
            {"(Member row '0)", "a"},
            {"(Member (Member row '3) 'f)", "s.f"},
            {"(Nth (Member row '3) '1)", "s.1"},
            {"(Member row '4)", "subquery1"},
        });
    }

    Y_UNIT_TEST(InvalidBindingsAndPayloadsAreOpaque) {
        AssertPrinted({
            {"(Member row 'invalid)", "f1(…)"},
            {"(Member row '4294967295)", "f1(…)"},
            {"(Member row '42)", "f1(…)"},
            {"(Int32 'invalid)", "f1(…)"},
            {"(Uint8 '256)", "f1(…)"},
            {"(Bool '2)", "f1(…)"},
        });
        TPrinterTestContext context;
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        auto bad = context.SharedSum(row, "invalid", 50);
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, bad)), "f1(…)");
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto truncated = ctx.NewAtom(pos, "x", TNodeFlags::BinaryContent);
        for (const auto* type : {"Int64", "Datetime", "TzTimestamp", "Double", "Bool"}) {
            auto literal = ctx.NewCallable(pos, type, {truncated});
            UNIT_ASSERT_VALUES_EQUAL_C(context.Print(context.Lambda(row, literal)), "f1(…)", type);
        }
        auto name = ctx.NewAtom(pos, TString(128 * 1024, '`'));
        auto parameter = ctx.NewCallable(pos, "Parameter", {name});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, parameter)), "f1(…)");
    }

    Y_UNIT_TEST(Literals) {
        AssertPrinted({
            {"(Int32 '10)", "10"},
            {"(Double '1.5)", "1.5"},
            {"(Double '3)", "3.0"},
            {"(Bool 'true)", "true"},
            {"(Decimal '\"1.25\" '10 '2)", "1.25"},
            {R"((String '"a\"b"))", R"("a\"b")"},
            {R"((String '"\0007\033a"))", R"("\0007\033a")"},
            {R"((Utf8 '"x"))", R"("x")"},
            {R"((Date '"2020-01-01"))", R"(Date("2020-01-01"))"},
            // Constant folding leaves dates and times as their internal values.
            {"(Date '18262)", R"(Date("2020-01-01"))"},
            {"(Datetime '0)", R"(Datetime("1970-01-01T00:00:00Z"))"},
            {"(Interval '86400000000)", R"(Interval("P1D"))"},
            {"(Nothing (OptionalType (DataType 'Int32)))", "NULL"},
            {"(Null)", "NULL"},
            {R"((Parameter '"$p" (DataType 'Int32)))", "$p"},
        });
    }

    Y_UNIT_TEST(LogicalPrecedence) {
        AssertPrinted({
            {"(And (Or (> (Member row '0) (Int32 '1)) (< (Member row '1) (Int32 '2))) (== (Member row '2) (Int32 '3)))",
                "(a > 1 OR b < 2) AND c = 3"},
            {"(Or (And (> (Member row '0) (Int32 '1)) (< (Member row '1) (Int32 '2))) (== (Member row '2) (Int32 '3)))",
                "(a > 1 AND b < 2) OR c = 3"},
            {"(And (And (> (Member row '0) (Int32 '1)) (> (Member row '1) (Int32 '1))) (> (Member row '2) (Int32 '1)))",
                "a > 1 AND b > 1 AND c > 1"},
            {"(Xor (Member row '0) (Or (Member row '1) (Member row '2)))", "a XOR (b OR c)"},
            {"(Not (> (Member row '0) (Int32 '1)))", "NOT (a > 1)"},
            {"(Not (Member row '0))", "NOT a"},
            {"(== (Not (Member row '0)) (Member row '1))", "(NOT a) = b"},
            {"(== (BitAnd (Member row '0) (Uint32 '7)) (Uint32 '1))", "(a & 7) = 1"},
            {"(Not (Not (Member row '0)))", "NOT (NOT a)"},
            {"(== (< (Member row '0) (Member row '1)) (Bool 'true))", "(a < b) = true"},
            {"(== (And (Member row '0) (Member row '1)) (Member row '2))", "(a AND b) = c"},
            // Degenerate conjunctions are printed as written.
            {"(And (Member row '0))", "And(a)"},
            {"(And)", "And()"},
        });
    }

    Y_UNIT_TEST(UuidAndTimezoneLiterals) {
        AssertPrinted({
            {R"((Uuid '"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"))",
                R"(Uuid("00000000-0000-0000-0000-000000000000"))"},
            {R"((TzDate '"18262,GMT"))", R"(TzDate("2020-01-01,GMT"))"},
            {R"((TzDatetime '"0,GMT"))", R"(TzDatetime("1970-01-01T00:00:00,GMT"))"},
            {R"((TzTimestamp '"1,GMT"))", R"(TzTimestamp("1970-01-01T00:00:00.000001,GMT"))"},
            {R"((TzDate32 '"-1,GMT"))", R"(TzDate32("1969-12-31,GMT"))"},
            {R"((TzDatetime64 '"-1,GMT"))", R"(TzDatetime64("1969-12-31T23:59:59,GMT"))"},
            {R"((TzTimestamp64 '"-1,GMT"))", R"(TzTimestamp64("1969-12-31T23:59:59.999999,GMT"))"},
        });
        TPrinterTestContext context;
        TStringStream bytes;
        NMiniKQL::SerializeTzDatetime(0, NMiniKQL::GetTimezoneId("GMT"), bytes);
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        auto literal = context.Ctx.NewCallable(context.Pos, "TzDatetime", {
            context.Ctx.NewAtom(context.Pos, bytes.Str(), TNodeFlags::BinaryContent)});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, literal)), R"(TzDatetime("1970-01-01T00:00:00,GMT"))");
    }

    Y_UNIT_TEST(MeaningfulWrappersStayVisible) {
        AssertPrinted({
            {"(Convert (Int32 '0) 'Int64)", "0"},
            {"(Convert (Int32 '-5) (DataType 'Int64))", "-5"},
            {"(Convert (Int32 '256) 'Uint8)", "Convert(256, Uint8)"},
            {"(Convert (Int32 '42) 'Double)", "Convert(42, Double)"},
            {"(Convert (Int32 '-1) 'Uint8)", "Convert(-1, Uint8)"},
            {"(Convert (Member row '0) (DataType 'Int64))", "Convert(a, Int64)"},
            {"(Exists (Just (Nothing (OptionalType (DataType 'Int32)))))", "Just(NULL) IS NOT NULL"},
            {"(Coalesce (Unwrap (Member row '0)) (Int32 '0))", "Coalesce(Unwrap(a), 0)"},
        });
    }

    Y_UNIT_TEST(FieldNamesAreQuoted) {
        AssertPrinted({
            {R"((Member (Member row '3) '"a.b"))", "s.`a.b`"},
            {R"((Member (Member row '3) '"a`b"))", "s.`a``b`"},
            {R"((Member (Member row '3) '"1"))", "s.`1`"},
            {R"((AsStruct '('"a+b" (Member row '0))))", "<|`a+b`: a|>"},
        });
        TExprContext ctx;
        TPlanProps props;
        const auto id = props.InfoUnitRegistry.Add(TInfoUnit("t.part", "a+b"));
        TUnorderedIUs live;
        live.Add(id);
        props.InfoUnitRegistry.FinalizeDisplayNames(live);
        const TPositionHandle pos;
        auto row = ctx.NewArgument(pos, "row");
        auto body = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, ToString(id))});
        auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), std::move(body));
        UNIT_ASSERT_VALUES_EQUAL(TExpression(lambda, &ctx, &props).ToExplainString(props.InfoUnitRegistry), "`t.part`.`a+b`");
    }

    Y_UNIT_TEST(ReservedIdentifiersAreQuoted) {
        const struct {
            TStringBuf Alias;
            TStringBuf Column;
            TStringBuf Expected;
        } cases[] = {
            {"not", "a", "`not`.a"},
            {"SeLeCt", "a", "`SeLeCt`.a"},
            {"", "where", "`where`"},
            {"", "ANY", "`ANY`"},
            {"", "distinct", "`distinct`"},
            {"", "compact", "`compact`"},
            {"", "true", "`true`"},
            {"t", "value", "t.value"},
            {"таблица", "имя", "`таблица`.`имя`"},
        };
        for (const auto& test : cases) {
            TExprContext ctx;
            TPlanProps props;
            const TPositionHandle pos;
            auto& registry = props.InfoUnitRegistry;
            const auto id = registry.Add(TInfoUnit(TString(test.Alias), TString(test.Column)));
            TUnorderedIUs live;
            live.Add(id);
            registry.FinalizeDisplayNames(live);
            auto row = ctx.NewArgument(pos, "row");
            auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, ToString(id))});
            auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), std::move(column));
            UNIT_ASSERT_VALUES_EQUAL(TExpression(lambda, &ctx, &props).ToExplainString(registry), test.Expected);
        }
    }

    Y_UNIT_TEST(NestedLambdaArgumentsAreDistinct) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto outer = ctx.NewArgument(pos, "x");
        auto inner = ctx.NewArgument(pos, "x");
        auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "3")});
        auto body = ctx.NewCallable(pos, "+", {outer, inner});
        auto innerMap = ctx.NewCallable(pos, "Map", {column, context.Lambda(inner, body)});
        auto outerMap = ctx.NewCallable(pos, "Map", {column, context.Lambda(outer, innerMap)});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, outerMap)),
            "Map(s, ($x) -> (Map(s, ($x_2) -> ($x + $x_2))))");
    }

    Y_UNIT_TEST(CutLambdaBodiesKeepTheirArguments) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto item = ctx.NewArgument(pos, "item");
        auto sum = item;
        for (int i = 0; i < 20; ++i) {
            sum = ctx.NewCallable(pos, "+", {sum, sum});
        }
        const auto printed = context.Print(context.Lambda(row, context.Lambda(item, sum)));
        UNIT_ASSERT_C(printed.Contains("f1($item)"), printed);
    }

    Y_UNIT_TEST(ParametersAreNotShadowedByLambdaArguments) {
        AssertPrinted({
            {R"((Parameter '"$lower bound" (DataType 'Int64)))", "$`lower bound`"},
            {R"((Parameter '"$lo`b" (DataType 'Int64)))", "$`lo``b`"},
            {R"((Map (Member row '3) (lambda '(from) (+ from (Parameter '$select (DataType 'Int32))))))",
                "Map(s, ($from) -> ($from + $select))"},
            {R"((Map (Member row '3) (lambda '(x) (+ x (Parameter '$x (DataType 'Int32))))))",
                "Map(s, ($x_2) -> ($x_2 + $x))"},
        });
    }

    Y_UNIT_TEST(SharedCompoundTypesStayBounded) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto typeNode = ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Int32")});
        const TTypeAnnotationNode* type = ctx.MakeType<TDataExprType>(EDataSlot::Int32);
        for (int i = 0; i < 20; ++i) {
            typeNode = ctx.NewCallable(pos, "TupleType", {typeNode, typeNode});
            type = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{type, type});
            typeNode->SetTypeAnn(ctx.MakeType<TTypeExprType>(type));
        }
        auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "0")});
        column->SetTypeAnn(type);
        auto cast = ctx.NewCallable(pos, "SafeCast", {column, typeNode});
        const auto printed = context.Print(context.Lambda(row, cast));
        UNIT_ASSERT_C(printed.size() <= 1024, printed.size());
        UNIT_ASSERT_C(printed.Contains("..."), printed);
    }

    Y_UNIT_TEST(DeepWrappersAndTypesAreCut) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "0")});
        auto value = column;
        auto type = ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Int32")});
        for (int i = 0; i < 1000; ++i) {
            value = ctx.NewCallable(pos, "Just", {value});
            type = ctx.NewCallable(pos, "OptionalType", {type});
        }
        UNIT_ASSERT_C(context.Print(context.Lambda(row, value)).Contains("f1(a)"), "Wrappers bypassed the budget");
        auto cast = ctx.NewCallable(pos, "SafeCast", {column, type});
        UNIT_ASSERT_C(context.Print(context.Lambda(row, cast)).Contains("f1("), "Type bypassed the budget");
    }

    Y_UNIT_TEST(WideLambdaArgumentsAreCut) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        TExprNode::TListType args;
        for (int i = 0; i < 20; ++i) {
            args.push_back(ctx.NewArgument(pos, TStringBuilder() << "x" << i));
        }
        auto body = args.front();
        auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, std::move(args)), std::move(body));
        const auto printed = context.Print(context.Lambda(row, lambda));
        UNIT_ASSERT_C(printed.EndsWith("... (4 more)) -> ($x0)"), printed);
    }

    Y_UNIT_TEST(ArithmeticPrecedence) {
        AssertPrinted({
            {"(* (+ (Member row '0) (Member row '1)) (Member row '2))", "(a + b) * c"},
            {"(+ (Member row '0) (* (Member row '1) (Member row '2)))", "a + b * c"},
            {"(- (- (Member row '0) (Member row '1)) (Member row '2))", "a - b - c"},
            {"(- (Member row '0) (- (Member row '1) (Member row '2)))", "a - (b - c)"},
            {"(/ (Member row '0) (* (Member row '1) (Member row '2)))", "a / (b * c)"},
            {"(> (+ (Member row '0) (Int32 '1)) (Member row '1))", "a + 1 > b"},
            {"(+ (BitAnd (Member row '0) (Member row '1)) (Member row '2))", "(a & b) + c"},
            {"(ShiftLeft (Member row '0) (+ (Member row '1) (Int32 '1)))", "a << (b + 1)"},
            {"(Concat (Concat (Member row '1) (String '\"x\")) (Member row '1))", "b || \"x\" || b"},
            {"(* (Concat (Member row '0) (Member row '1)) (Member row '2))", "(a || b) * c"},
            {"(DecimalMul (DecimalAdd (Member row '0) (Member row '1)) (Member row '2))", "(a + b) * c"},
        });
    }

    Y_UNIT_TEST(UnaryOperators) {
        AssertPrinted({
            {"(Minus (Member row '0))", "-a"},
            {"(Minus (+ (Member row '0) (Member row '1)))", "-(a + b)"},
            {"(Minus (Int32 '-1))", "-(-1)"},
            {"(- (Member row '0) (Int32 '-1))", "a - -1"},
            {"(BitNot (Member row '0))", "~a"},
        });
    }

    Y_UNIT_TEST(Predicates) {
        AssertPrinted({
            {"(Exists (Member row '0))", "a IS NOT NULL"},
            {"(Not (Exists (Member row '0)))", "a IS NULL"},
            {"(Not (Not (Exists (Member row '0))))", "a IS NOT NULL"},
            {"(SqlIn (AsList (Int32 '1) (Int32 '2)) (Member row '0) '('('ansi)))", "a IN (1, 2)"},
            {"(Not (SqlIn (AsList (Int32 '1) (Int32 '2)) (Member row '0) '('('ansi))))", "a NOT IN (1, 2)"},
            {"(SqlIn '((Int32 '1) (Int32 '2)) (Member row '0) '('('ansi)))", "a IN (1, 2)"},
            {"(SqlIn (Member row '3) (+ (Member row '0) (Int32 '1)) '('('ansi)))", "a + 1 IN s"},
            {"(SqlIn '((Int32 '1) (Null)) (Member row '0) '('('ansi)))", "a IN (1, NULL)"},
            {"(SqlIn '((Int32 '1) (Null)) (Member row '0) '())", "a IN (1, NULL) [legacy]"},
            {"(Not (SqlIn '() (Member row '0) '()))", "a NOT IN () [legacy]"},
            {"(AggrEquals (Member row '0) (Member row '1))", "a IS NOT DISTINCT FROM b"},
            {"(AggrNotEquals (Member row '0) (Member row '1))", "a IS DISTINCT FROM b"},
            {"(IsDistinctFrom (Member row '0) (Member row '1))", "a IS DISTINCT FROM b"},
            {"(IsNotDistinctFrom (Member row '0) (Member row '1))", "a IS NOT DISTINCT FROM b"},
            {"(And (Exists (Member row '0)) (Member row '1))", "a IS NOT NULL AND b"},
        });
    }

    Y_UNIT_TEST(PredicateContextDoesNotLeakIntoValues) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = context.OptionalColumn(row, "0");
        auto number = [&](TStringBuf n) { return ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, n)}); };
        auto guarded = [&](TStringBuf op, TStringBuf n) {
            return ctx.NewCallable(pos, "Coalesce", {ctx.NewCallable(pos, op, {column, number(n)}),
                ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "false")})});
        };
        auto low = guarded(">=", "1");
        auto high = guarded("<=", "5");
        auto range = ctx.NewCallable(pos, "And", {low, high});
        TExpression expression(context.Lambda(row, range), &ctx, &context.Props);
        const auto& registry = context.Props.InfoUnitRegistry;
        TExplainContext explain;
        constexpr auto predicate = TExplainContext::EExpressionUse::Predicate;
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, registry, predicate), "a BETWEEN 1 AND 5");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, registry), "Coalesce(a >= 1, false) AND Coalesce(a <= 5, false)");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, registry, predicate), "a BETWEEN 1 AND 5");

        auto negated = ctx.NewCallable(pos, "Not", {low});
        auto either = ctx.NewCallable(pos, "Or", {negated, high});
        TExpression disjunction(context.Lambda(row, either), &ctx, &context.Props);
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(disjunction, registry, predicate),
            "NOT Coalesce(a >= 1, false) OR a <= 5");
        TExpression exclusive(context.Lambda(row, ctx.NewCallable(pos, "Xor", {low, high})), &ctx, &context.Props);
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(exclusive, registry, predicate),
            "Coalesce(a >= 1, false) XOR Coalesce(a <= 5, false)");
    }

    Y_UNIT_TEST(DictionaryMembershipRequiresMatchingBranches) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        const auto row = ctx.NewArgument(pos, "row");
        const auto column = context.OptionalColumn(row, "0");
        const auto yes = ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "true")});
        const auto no = ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "false")});
        const auto number = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "5")});
        const auto type = ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "Int32")});
        const auto items = ctx.NewCallable(pos, "List", {ctx.NewCallable(pos, "ListType", {type}), number});
        const auto* int32 = ctx.MakeType<TDataExprType>(EDataSlot::Int32);
        items->SetTypeAnn(ctx.MakeType<TListExprType>(int32));
        const auto key = ctx.NewArgument(pos, "key");
        const auto value = ctx.NewArgument(pos, "value");
        const auto needle = ctx.NewArgument(pos, "x");
        needle->SetTypeAnn(int32);
        const auto settings = ctx.NewList(pos, {ctx.NewAtom(pos, "One"), ctx.NewAtom(pos, "Auto")});
        const auto payload = context.Lambda(value, ctx.NewCallable(pos, "Void", {}));
        const auto makeTest = [&](const TExprNode::TPtr& keyBody, const TExprNode::TPtr& ifNull, TExprNode::TPtr input = {}) {
            const auto dict = ctx.NewCallable(pos, "ToDict", {items, context.Lambda(key, keyBody), payload, settings});
            const auto contains = context.Lambda(needle, ctx.NewCallable(pos, "Contains", {dict, needle}));
            const auto probe = ctx.NewCallable(pos, "IfPresent", {input ? input : column, contains, no});
            return ctx.NewCallable(pos, "If", {ctx.NewCallable(pos, "Exists", {column}),
                ctx.NewCallable(pos, "If", {probe, yes, no}),
                ctx.NewCallable(pos, "If", {ctx.NewCallable(pos, "HasItems", {dict}), ifNull, no})});
        };
        const auto render = [&](const TExprNode::TPtr& body, TExplainContext::EExpressionUse use) {
            const TExpression expr(context.Lambda(row, body), &ctx, &context.Props);
            return TExplainContext().FormatExpression(expr, context.Props.InfoUnitRegistry, use);
        };
        constexpr auto predicate = TExplainContext::EExpressionUse::Predicate;
        const auto in = makeTest(key, no);
        UNIT_ASSERT_VALUES_EQUAL(render(in, predicate), "a IN (5)");
        UNIT_ASSERT_VALUES_EQUAL(render(ctx.NewCallable(pos, "Not", {makeTest(key, yes)}), predicate), "a NOT IN (5)");
        UNIT_ASSERT(render(in, TExplainContext::EExpressionUse::Value).StartsWith("If("));
        UNIT_ASSERT(render(ctx.NewCallable(pos, "Not", {in}), predicate).StartsWith("NOT If("));
        UNIT_ASSERT(render(makeTest(key, yes), predicate).StartsWith("If("));
        UNIT_ASSERT(render(makeTest(number, no), predicate).Contains("ToDict("));

        const auto optional = ctx.NewCallable(pos, "OptionalType", {type});
        const auto nullable = ctx.NewCallable(pos, "List", {ctx.NewCallable(pos, "ListType", {optional}),
            ctx.NewCallable(pos, "Nothing", {optional})});
        nullable->SetTypeAnn(ctx.MakeType<TListExprType>(column->GetTypeAnn().Get()));
        const auto set = ctx.NewCallable(pos, "ToDict", {nullable, context.Lambda(key, key), payload, settings});
        UNIT_ASSERT_VALUES_EQUAL(render(ctx.NewCallable(pos, "Contains", {set, column}), predicate), "Contains(Set<Int32?>(NULL), a)");

        // A plain cast can round a key. Dropping it would change the comparison.
        const auto cast = ctx.NewCallable(pos, "SafeCast", {column, optional});
        cast->SetTypeAnn(column->GetTypeAnn().Get());
        column->SetTypeAnn(ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Double)));
        UNIT_ASSERT(render(makeTest(key, no, cast), predicate).Contains("CAST(a AS Int32?)"));
    }

    Y_UNIT_TEST(SaturatingAddRequiresUnsignedOverflowGuard) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        const auto row = ctx.NewArgument(pos, "row");
        const auto a = context.SharedSum(row, "0", 0);
        const auto b = context.SharedSum(row, "1", 0);
        const auto sum = ctx.NewCallable(pos, "+", {a, b});
        const auto maximum = ctx.NewCallable(pos, "Uint64", {ctx.NewAtom(pos, "18446744073709551615")});
        const auto guard = [&](const TExprNode::TPtr& bound, const TExprNode::TPtr& fallback, const TExprNode::TPtr& result) {
            const auto condition = ctx.NewCallable(pos, "<", {sum, bound});
            return context.Print(context.Lambda(row, ctx.NewCallable(pos, "If", {condition, fallback, result})));
        };
        const auto* uint64 = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        a->SetTypeAnn(uint64);
        b->SetTypeAnn(uint64);
        UNIT_ASSERT_VALUES_EQUAL(guard(a, maximum, sum), "SaturatingAdd(a, b)");
        const auto other = ctx.NewCallable(pos, "Uint64", {ctx.NewAtom(pos, "42")});
        UNIT_ASSERT_VALUES_EQUAL(guard(a, other, sum), "If(a + b < a, 42, a + b)");
        UNIT_ASSERT_VALUES_EQUAL(guard(a, maximum, b), "If(a + b < a, 18446744073709551615, b)");
        UNIT_ASSERT_VALUES_EQUAL(guard(sum, maximum, sum), "If(a + b < a + b, 18446744073709551615, a + b)");
        const auto* int64 = ctx.MakeType<TDataExprType>(EDataSlot::Int64);
        a->SetTypeAnn(int64);
        b->SetTypeAnn(int64);
        UNIT_ASSERT_VALUES_EQUAL(guard(a, maximum, sum), "If(a + b < a, 18446744073709551615, a + b)");
    }

    Y_UNIT_TEST(SharedExpressionRespectsResultSetBindings) {
        TPrinterTestContext context;
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        auto column = context.SharedSum(row, "0", 0);
        const TExpression expression(context.Lambda(row, column), &context.Ctx, &context.Props);
        TInfoUnitRegistry other;
        TUnorderedIUs live;
        live.Add(other.Add(TInfoUnit("renamed")));
        other.FinalizeDisplayNames(live);

        TExplainContext explain;
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, context.Props.InfoUnitRegistry), "a");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, other), "renamed");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expression, context.Props.InfoUnitRegistry), "a");
    }

    Y_UNIT_TEST(ComparisonShorthandRequiresMatchingBounds) {
        AssertPrinted({
            {"(And (>= (Member row '0) (Int32 '1)) (<= (Member row '0) (Int32 '4)))", "a BETWEEN 1 AND 4"},
            {"(And (>= (Member row '0) (Int32 '1)) (<= (Member row '0) (Double '4.5)))", "a >= 1 AND a <= 4.5"},
            {"(And (>= (Member row '0) (Decimal '1 '12 '2)) (<= (Member row '0) (Decimal '5 '12 '2)))", "a BETWEEN 1 AND 5"},
            {"(And (>= (Member row '0) (Decimal '1 '12 '2)) (<= (Member row '0) (Decimal '5 '12 '3)))", "a >= 1 AND a <= 5"},
            {"(Or (< (Member row '0) (Int32 '0)) (> (Member row '0) (Int32 '0)))", "a < 0 OR a > 0"},
            {"(Or (== (Random) (Int32 '1)) (== (Random) (Int32 '2)))", "Random() = 1 OR Random() = 2"},
            {"(Or (== (Member row '0) (Int32 '1)) (== (Member row '0) (Null)))", "a = 1 OR a = NULL"},
            {"(Lookup (ToIndexDict (AsList (Member row '0) (Member row '1))) (Uint64 '1))", "[a, b][1]"},
        });
    }

    Y_UNIT_TEST(Calls) {
        AssertPrinted({
            {R"((Min (Uint64 '3) (Parameter '"$limit" (DataType 'Uint64))))", "Min(3,$limit)"},
            {"(< (Coalesce (Member row '0) (Int32 '0)) (Int32 '5))", "Coalesce(a, 0) < 5"},
            {"(And (> (Member row '0) (Int32 '1)) (StartsWith (Member row '1) (String '\"ab\")))",
                "a > 1 AND StartsWith(b, \"ab\")"},
            {"(Apply (Udf 'String.Contains) (Member row '1) (String '\"x\"))", "String::Contains(b, \"x\")"},
            {"(Apply (Udf 'Foo) (Member row '1))", "Foo(b)"},
            {"(If (Member row '0) (Member row '1) (Member row '2))", "If(a, b, c)"},
            {"(If (Coalesce (> (Member row '0) (Int32 '0)) (Bool 'false)) (Member row '1) (Member row '2))", "If(a > 0, b, c)"},
            {"(If (Coalesce (Member row '0) (Bool 'true)) (Member row '1) (Member row '2))", "If(Coalesce(a, true), b, c)"},
            {"(Map (Member row '3) (lambda '(x) (+ x (Int32 '1))))", "Map(s, ($x) -> ($x + 1))"},
            {"(Fold (Member row '3) (Int32 '0) (lambda '(x y) (+ x y)))", "Fold(s, 0, ($x, $y) -> ($x + $y))"},
            {"(AsList (Member row '0) (Int32 '1))", "[a, 1]"},
            {"'((Member row '0))", "(a,)"},
            {"(AsStruct '('x (Member row '0)) '('y (Int32 '1)))", "<|x: a, y: 1|>"},
        });
    }

    Y_UNIT_TEST(PostgresOperatorsAndCalls) {
        AssertPrinted({
            {"(PgResolvedOp '= '96 (Member row '0) (PgConst '42 (PgType 'int4)))", R"(a = Pg::int4("42"))"},
            {"(PgOp '<> (Member row '0) (Member row '1))", "a <> b"},
            {"(PgResolvedCall 'lower '870 '() (Member row '3))", "Pg::lower(s)"},
            {"(PgAnd (PgNot (Member row '0)) (PgOr (Member row '1) (Member row '2)))", "NOT a AND (b OR c)"},
        });
    }

    Y_UNIT_TEST(ConfiguredUdfsStayVisible) {
        AssertPrinted({
            {R"((Apply (Udf 'Re2.Match '((String '"a.*") (AsStruct '('CaseSensitive (Bool 'false))))) (Member row '1)))",
                R"(Re2::Match("a.*", <|CaseSensitive: false|>)(b))"},
            {"(Apply (Udf 'Foo (Member row '0)) (Member row '1))", "Foo(a)(b)"},
            {R"((Apply (Udf 'Foo (Void) (VoidType) '"mode") (Member row '1)))",
                R"(Foo[type = "mode"](b))"},
            {R"((Apply (Udf 'Foo '((Int32 '1) (Null))) (Member row '1)))", "Foo(1, NULL)(b)"},
            {R"((NamedApply (Udf 'M.Func) '((Int32 '1)) (AsStruct '('flag (Bool 'true)))))", "M::Func(1, true AS flag)"},
            {R"((Apply (AssumeStrict (Udf 'M.Func)) (Member row '1)))", "M::Func(b)"},
            {R"((Apply (Udf 'Foo (Void) (VoidType) '"") (Member row '1)))", "Foo(b)"},
        });
    }

    Y_UNIT_TEST(Wrappers) {
        AssertPrinted({
            {"(Just (Convert (Member row '0) (DataType 'Int64)))", "Just(Convert(a, Int64))"},
            {"(> (Unwrap (Member row '0)) (Int32 '1))", "Unwrap(a) > 1"},
            {"(SafeCast (Member row '0) (OptionalType (DataType 'Int64)))", "CAST(a AS Int64?)"},
            {"(SafeCast (Member row '0) (DataType 'Decimal '10 '2))", "CAST(a AS Decimal(10,2))"},
            {"(SafeCast (Member row '0) (StructType))", "CAST(a AS Struct<>)"},
            {"(SafeCast (Member row '0) (ListType (TupleType (DataType 'Int32) (OptionalType (DataType 'Utf8)))))",
                "CAST(a AS List<Tuple<Int32, Utf8?>>)"},
            {"(SafeCast (Member row '0) (StructType '('x (DataType 'Int32))))", "CAST(a AS Struct<x: Int32>)"},
            {R"((Foo '"" '"a b"))", R"(Foo("", "a b"))"},
        });
    }

    Y_UNIT_TEST(OptionalToStringConversionsAreCompact) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "1")});
        column->SetTypeAnn(ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Utf8)));
        auto item = ctx.NewArgument(pos, "item");
        auto toString = ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), ctx.NewCallable(pos, "ToString", {item}));
        auto body = ctx.NewCallable(pos, "StartsWith", {
            ctx.NewCallable(pos, "Map", {column, toString}),
            ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, "ab")}),
        });
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(body))), R"(StartsWith(ToString(b), "ab"))");

        auto flatMap = ctx.NewCallable(pos, "FlatMap", {column,
            context.Lambda(item, ctx.NewCallable(pos, "Just", {ctx.NewCallable(pos, "ToString", {item})}))});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(flatMap))), "ToString(b)");
    }

    Y_UNIT_TEST(SharedOptionalConversionLambdaKeepsItsScope) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto item = ctx.NewArgument(pos, "item");
        auto toString = context.Lambda(item, ctx.NewCallable(pos, "ToString", {item}));
        auto list = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "3")});
        list->SetTypeAnn(ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Int32)));
        auto body = ctx.NewCallable(pos, "AsTuple", {
            ctx.NewCallable(pos, "Map", {context.OptionalColumn(row, "0"), toString}),
            ctx.NewCallable(pos, "Map", {context.OptionalColumn(row, "1"), toString}),
            // Reuse the same lambda over a list, where its argument must stay local.
            ctx.NewCallable(pos, "Map", {list, toString}),
        });
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(body))),
            "(ToString(a), ToString(b), Map(s, ($item) -> (ToString($item))))");
    }

    Y_UNIT_TEST(OptionalUdfNeedsAutoMapAndOneUseOfItsArgument) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = context.OptionalColumn(row, "0");
        auto item = ctx.NewArgument(pos, "item");
        const auto* type = ctx.MakeType<TDataExprType>(EDataSlot::Int32);
        auto render = [&](ui64 flags, TExprNode::TPtr second) {
            auto udf = ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, "M.Func"), ctx.NewCallable(pos, "Void", {})});
            TVector<TCallableExprType::TArgumentInfo> arguments{{type, {}, flags}, {type, {}, 0}};
            udf->SetTypeAnn(ctx.MakeType<TCallableExprType>(type, arguments, 0, TStringBuf{}));
            auto call = ctx.NewCallable(pos, "Apply", {udf, item, second});
            auto map = ctx.NewCallable(pos, "Map", {column, context.Lambda(item, call)});
            return context.Print(context.Lambda(row, map));
        };
        auto literal = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "1")});
        constexpr auto autoMap = NUdf::ICallablePayload::TArgumentFlags::AutoMap;
        UNIT_ASSERT_VALUES_EQUAL(render(autoMap, literal), "M::Func(a, 1)");
        UNIT_ASSERT_VALUES_EQUAL(render(0, literal), "Map(a, ($item) -> (M::Func($item, 1)))");
        UNIT_ASSERT_VALUES_EQUAL(render(autoMap, item), "Map(a, ($item) -> (M::Func($item, $item)))");
    }

    Y_UNIT_TEST(OptionalMapsPreserveNullGuard) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = context.OptionalColumn(row, "0");
        auto item = ctx.NewArgument(pos, "item");
        auto one = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "1")});
        for (const auto* callable : {"Map", "FlatMap"}) {
            auto value = TStringBuf(callable) == "Map" ? one : ctx.NewCallable(pos, "Just", {one});
            auto mapped = ctx.NewCallable(pos, callable, {column, context.Lambda(item, value)});
            const TString expected = TStringBuilder() << callable << "(a, ($item) -> (1))";
            UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, mapped)), expected);
            auto exists = ctx.NewCallable(pos, "Exists", {mapped});
            UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(exists))), expected + " IS NOT NULL");
        }
    }

    Y_UNIT_TEST(OptionalMapsKeepNonPropagatingBodies) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = context.OptionalColumn(row, "0");
        // The lambda receives an optional itself. Coalesce must not consume the
        // missing outer optional, and ToString must not flatten the two layers.
        column->SetTypeAnn(ctx.MakeType<TOptionalExprType>(column->GetTypeAnn().Get()));
        auto item = ctx.NewArgument(pos, "item");
        auto fallback = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "1")});
        auto coalesce = ctx.NewCallable(pos, "Coalesce", {item, fallback});
        auto mapped = ctx.NewCallable(pos, "Map", {column, context.Lambda(item, coalesce)});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(mapped))),
            "Map(a, ($item) -> (Coalesce($item, 1)))");
        auto toString = ctx.NewCallable(pos, "ToString", {item});
        mapped = ctx.NewCallable(pos, "Map", {column, context.Lambda(item, toString)});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, std::move(mapped))),
            "Map(a, ($item) -> (ToString($item)))");
    }

    Y_UNIT_TEST(NestedOptionalMapsStayBounded) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto node = context.OptionalColumn(row, "0");
        const auto* type = node->GetTypeAnn().Get();
        // Substituting rendered arguments doubles the text at every level,
        // producing megabytes from a small expression under the node budget.
        for (int i = 0; i < 20; ++i) {
            auto item = ctx.NewArgument(pos, "item");
            auto sum = ctx.NewCallable(pos, "+", {item, item});
            node = ctx.NewCallable(pos, "Map", {node, context.Lambda(item, sum)});
            node->SetTypeAnn(type);
        }
        const auto printed = context.Print(context.Lambda(row, std::move(node)));
        UNIT_ASSERT_C(printed.size() <= 1024, printed.size());
        UNIT_ASSERT_C(printed.Contains("a"), printed);
    }

    Y_UNIT_TEST(LongListsAreElided) {
        TStringBuilder values;
        for (int i = 0; i < 20; ++i) {
            values << " (Int32 '" << i << ")";
        }
        TPrinterTestContext context;
        UNIT_ASSERT_VALUES_EQUAL(context.Print(TStringBuilder() << "(SqlIn (AsList" << values << ") (Member row '0) '('('ansi)))"),
            "a IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, ... (4 more))");
    }

    Y_UNIT_TEST(LongItemsKeepCompletePrefixAndCount) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto text = ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, TString(120, 'z'))});
        auto list = ctx.NewCallable(pos, "AsList", TExprNode::TListType(20, text));
        auto printed = context.Print(context.Lambda(row, list));
        UNIT_ASSERT_C(printed.StartsWith("[\"zzz") && printed.EndsWith("\", ... (13 more)]"), printed);
        UNIT_ASSERT_C(printed.size() <= 1024, printed.size());
    }

    Y_UNIT_TEST(HugeListsOnlyVisitDisplayedItems) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        const auto row = ctx.NewArgument(pos, "row");
        auto values = ctx.NewCallable(pos, "AsList", TExprNode::TListType(5000, ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "5")})));
        auto column = ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, "1")});
        auto options = ctx.NewList(pos, {ctx.NewList(pos, {ctx.NewAtom(pos, "ansi")})});
        auto in = ctx.NewCallable(pos, "SqlIn", {values, column, options});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, in)),
            "b IN (5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, ... (4984 more))");
    }

    Y_UNIT_TEST(StringPreviewsEndAtUtf8Boundaries) {
        TPrinterTestContext context;
        const auto value = TString(31, 'x') + "雪" + TString(99, 'y') + "雪" + TString(14, 'z');
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        auto text = context.Ctx.NewCallable(context.Pos, "Utf8", {context.Ctx.NewAtom(context.Pos, value)});
        UNIT_ASSERT_VALUES_EQUAL(context.Print(context.Lambda(row, text)),
            TStringBuilder() << '"' << TString(31, 'x') << "\"…\"" << TString(14, 'z') << "\" (150 bytes)");
    }

    Y_UNIT_TEST(WideConjunctionsAreCut) {
        TStringBuilder conjuncts;
        for (int i = 0; i < 300; ++i) {
            conjuncts << " (== (Member row '0) (Int32 '" << i << "))";
        }
        TPrinterTestContext context;
        const auto printed = context.Print(TStringBuilder() << "(And" << conjuncts << ")");
        UNIT_ASSERT_C(printed.StartsWith("a = 0 AND a = 1 AND "), printed);
        UNIT_ASSERT_C(printed.EndsWith(" AND ... (284 more)"), printed);

        auto row = context.Ctx.NewArgument(context.Pos, "row");
        auto a = context.Ctx.NewCallable(context.Pos, "Member", {row, context.Ctx.NewAtom(context.Pos, "0")});
        auto nested = a;
        for (int i = 1; i < 300; ++i) {
            nested = context.Ctx.NewCallable(context.Pos, "Or", {nested, a});
        }
        const auto chain = context.Print(context.Lambda(row, nested));
        UNIT_ASSERT_C(chain.StartsWith("a OR a OR ") && chain.EndsWith(" OR ... (284 more)"), chain);
    }

    Y_UNIT_TEST(DisjunctionChecksTheOmittedTail) {
        TPrinterTestContext context;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto row = ctx.NewArgument(pos, "row");
        auto column = context.SharedSum(row, "0", 0);
        auto value = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "1")});
        auto term = ctx.NewCallable(pos, "==", {column, value});
        auto same = ctx.NewCallable(pos, "Or", TExprNode::TListType(20, term));
        const auto folded = context.Print(context.Lambda(row, same));
        UNIT_ASSERT_C(folded.StartsWith("a IN (1, 1") && folded.EndsWith("... (4 more))"), folded);
        auto terms = same->ChildrenList();
        terms.back() = ctx.NewCallable(pos, "==", {context.SharedSum(row, "1", 0), value});
        const auto mixed = context.Print(context.Lambda(row, ctx.NewCallable(pos, "Or", std::move(terms))));
        UNIT_ASSERT_C(mixed.StartsWith("a = 1 OR ") && mixed.EndsWith(" OR ... (4 more)"), mixed);

        // The entire chain cannot be verified or counted within the work limit.
        auto shared = term;
        for (int i = 0; i < 40; ++i) {
            shared = ctx.NewCallable(pos, "Or", {shared, shared});
        }
        const auto partial = context.Print(context.Lambda(row, shared));
        UNIT_ASSERT_C(partial.StartsWith("a = 1 OR ") && partial.EndsWith(" OR ..."), partial);
        UNIT_ASSERT_C(partial.size() <= 1024, partial.size());
    }

    Y_UNIT_TEST(PlanBudgetKeepsEarlierRenderingsStable) {
        TPrinterTestContext context;
        TExplainContext explain;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        auto first = ctx.NewCallable(pos, "Int32", {ctx.NewAtom(pos, "1")});
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatScalar(first), "1");
        auto name = ctx.NewAtom(pos, TString(900, 'p'));
        TString text;
        for (int i = 0; i < 1500; ++i) {
            text = explain.FormatScalar(ctx.NewCallable(pos, "Parameter", {name}));
            if (text == "…") break;
            UNIT_ASSERT_VALUES_EQUAL(text.size(), 901u);
        }
        UNIT_ASSERT_VALUES_EQUAL(text, "…");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatScalar(first), "1");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatScalar(ctx.NewCallable(pos, "Null", {})), "…");
    }

    Y_UNIT_TEST(SharedSubtreesAreCut) {
        TPrinterTestContext context;
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        const auto printed = context.Print(context.Lambda(row, context.SharedSum(row, "0", 40)));
        UNIT_ASSERT_VALUES_EQUAL(printed, "f1(a)");
    }

    Y_UNIT_TEST(StandaloneOperatorSharesPlaceholderNames) {
        TPrinterTestContext context;
        const auto makeExpr = [&](TStringBuf id) {
            auto row = context.Ctx.NewArgument(context.Pos, "row");
            auto body = context.SharedSum(row, id, 40);
            return TExpression(context.Lambda(row, body), &context.Ctx, &context.Props);
        };
        TOpLimit limit(MakeIntrusive<TOpEmptySource>(context.Pos), context.Pos, makeExpr("0"), makeExpr("1"), EOpPhase::Final);
        const auto json = limit.ToJson(0, context.Props.InfoUnitRegistry);
        UNIT_ASSERT_VALUES_EQUAL(json["Limit"].GetStringSafe(), "f1(a)");
        UNIT_ASSERT_VALUES_EQUAL(json["Offset"].GetStringSafe(), "f2(b)");
    }

    Y_UNIT_TEST(SharedContextDecodesLiteralsOnceAndKeepsNames) {
        TPrinterTestContext context;
        TExplainContext explain;
        auto& ctx = context.Ctx;
        const auto pos = context.Pos;
        const auto row = ctx.NewArgument(pos, "row");
        const auto date = ctx.NewCallable(pos, "Date", {ctx.NewAtom(pos, "18262")});
        const TExpression expr(context.Lambda(row, date), &ctx, &context.Props);
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expr, context.Props.InfoUnitRegistry), R"(Date("2020-01-01"))");
        const auto work = explain.Evaluation().GetUsage().Work;
        UNIT_ASSERT(work > 0);
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(expr, context.Props.InfoUnitRegistry), R"(Date("2020-01-01"))");
        UNIT_ASSERT_VALUES_EQUAL(explain.Evaluation().GetUsage().Work, work);

        const auto wide = ctx.NewCallable(pos, "Utf8", {ctx.NewAtom(pos, TString(70 * 1024, 'x'))});
        const TExpression large(context.Lambda(row, wide), &ctx, &context.Props);
        UNIT_ASSERT_VALUES_EQUAL(explain.UnknownExpressionName(date), "f1");
        UNIT_ASSERT_VALUES_EQUAL(explain.FormatExpression(large, context.Props.InfoUnitRegistry),
            TStringBuilder() << '"' << TString(32, 'x') << "\"…\"" << TString(16, 'x') << "\" (71680 bytes)");
        UNIT_ASSERT_VALUES_EQUAL(explain.DescribeOpaqueExpression(wide), "f2(…)");
        UNIT_ASSERT_VALUES_EQUAL(explain.Evaluation().GetUsage().Work, work);
    }

    Y_UNIT_TEST(CutArgumentsAreCounted) {
        TPrinterTestContext context;
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        // The first argument alone is over the budget, so the other two are elided.
        auto sum = context.SharedSum(row, "0", 9);
        const auto printed = context.Print(context.Lambda(row, context.Ctx.NewCallable(context.Pos, "Foo", {sum, sum, sum})));
        UNIT_ASSERT_C(printed.StartsWith("Foo(") && printed.EndsWith(", ... (2 more))"), printed);
    }

    Y_UNIT_TEST(CutSubqueriesShowTheirArguments) {
        TPrinterTestContext context;
        auto row = context.Ctx.NewArgument(context.Pos, "row");
        const auto printed = context.Print(context.Lambda(row, context.SharedSum(row, "4", 40)));
        UNIT_ASSERT_VALUES_EQUAL(printed, "f1(a, subquery1)");
    }
}

} // namespace NKikimr::NKqp
