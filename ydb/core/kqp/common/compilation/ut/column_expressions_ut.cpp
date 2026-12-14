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
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GetColumns(0).GetType(), "String");
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GetColumns(1).GetExpression().GetSql().GetText(), "Length(value)");
        UNIT_ASSERT(request.Record.ByteSizeLong() < 1024);
    }
}

} // namespace NKikimr::NKqp
