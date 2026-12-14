#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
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
        column.SetName("generated");
        column.SetType("Uint64");
        column.MutableDefaultFromExpression()->SetExprText("Length(value)");

        NPrivateEvents::TEvValidateColumnExpressionsRequest request(schema);
        const auto& generated = request.Record.GetInput().GetGenerated();
        UNIT_ASSERT_VALUES_EQUAL(generated.DependencyColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumns(0).GetColumn().GetType(), "String");
        UNIT_ASSERT_VALUES_EQUAL(generated.ExpressionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(generated.GetExpressions(0).GetSql().GetText(), "Length(value)");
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
        UNIT_ASSERT(!defaults.Record.GetInput().HasGenerated());
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().ArbitraryDefaultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(defaults.Record.GetInput().GetArbitraryDefaults(0).GetColumn().GetName(), "added");

        expression.SetWritable(false);
        const NPrivateEvents::TEvValidateColumnExpressionsRequest generated(schema, TInstant::Max(), &validateAdded);
        const auto& input = generated.Record.GetInput().GetGenerated();
        UNIT_ASSERT_VALUES_EQUAL(input.ExpressionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetExpressions(0).GetColumn().GetName(), "added");
        UNIT_ASSERT_VALUES_EQUAL(input.DependencyColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(input.GetDependencyColumns(0).GetColumn().GetName(), "existing");
        UNIT_ASSERT(input.GetDependencyColumns(0).GetGenerated());
    }
}

} // namespace NKikimr::NKqp
