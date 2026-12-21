#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(ColumnExpressionValidation) {
    Y_UNIT_TEST(ValidationRequestOmitsLiteralDefaults) {
        NKikimrSchemeOp::TTableDescription schema;
        auto& literal = *schema.AddColumns();
        literal.SetName("value");
        literal.SetType("String");
        literal.MutableDefaultFromLiteral()->mutable_value()->set_bytes_value(TString(256 * 1024, 'x'));

        auto& column = *schema.AddColumns();
        column.SetName("length");
        column.SetType("Uint64");
        auto& length = *column.MutableDefaultFromExpression();
        length.SetExprText("Length(value)");
        length.AddDependencyColumnNames("value");

        auto& constant = *schema.AddColumns();
        constant.SetName("constant");
        constant.SetType("Uint64");
        constant.MutableDefaultFromExpression()->SetExprText("1ul");

        NPrivateEvents::TEvValidateColumnExpressionsRequest request(schema);
        const auto& input = request.Record.GetInput();
        UNIT_ASSERT_VALUES_EQUAL(input.ContextColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetContextColumns(0).GetType(), "String");
        UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), 2);
        const auto& generated = input.GetGenerated(0).GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(generated.GetExprText(), "Length(value)");
        UNIT_ASSERT_VALUES_EQUAL(generated.DependencyColumnNamesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumnNames(0), "value");
        UNIT_ASSERT_VALUES_EQUAL(input.GetGenerated(1).GetDefaultFromExpression().DependencyColumnNamesSize(), 0);
        UNIT_ASSERT(request.Record.ByteSizeLong() < 1024);
    }

    Y_UNIT_TEST(ValidationRequestSeparatesDefaultsFromGeneratedContext) {
        NKikimrSchemeOp::TTableDescription schema;
        auto& existing = *schema.AddColumns();
        existing.SetName("existing");
        existing.SetType("Uint64");
        existing.MutableDefaultFromExpression()->SetExprText("1ul");

        auto& added = *schema.AddColumns();
        added.SetName("added");
        added.SetType("Uint64");
        auto& expression = *added.MutableDefaultFromExpression();
        expression.SetWritable(true);
        expression.SetExprText("2ul");

        const THashSet<TString> validateAdded{"added"};
        const NPrivateEvents::TEvValidateColumnExpressionsRequest defaults(schema, TInstant::Max(), &validateAdded);
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().GeneratedSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().ContextColumnsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().ArbitraryDefaultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().GetArbitraryDefaults(0).GetName(), "added");

        expression.SetWritable(false);
        const NPrivateEvents::TEvValidateColumnExpressionsRequest generated(schema, TInstant::Max(), &validateAdded);
        const auto& input = generated.Record.GetInput();
        UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetGenerated(0).GetName(), "added");
        UNIT_ASSERT_VALUES_EQUAL(input.ContextColumnsSize(), 1);
        const auto& contextColumn = input.GetContextColumns(0);
        UNIT_ASSERT_VALUES_EQUAL(contextColumn.GetName(), "existing");
        UNIT_ASSERT(contextColumn.HasDefaultFromExpression());
        UNIT_ASSERT(!contextColumn.GetDefaultFromExpression().GetWritable());
        UNIT_ASSERT(!contextColumn.GetDefaultFromExpression().HasExprText());
    }
}

} // namespace NKikimr::NKqp
