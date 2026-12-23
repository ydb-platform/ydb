#include <ydb/public/lib/ydb_cli/common/format.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

using namespace NYdb::NConsoleClient;

Y_UNIT_TEST_SUITE(TResultSetPrinterTest) {
    Y_UNIT_TEST(PrettyHeaderAppearsOncePerResultSet) {
        Ydb::ResultSet part;
        auto* column = part.add_columns();
        column->set_name("order_id");
        column->mutable_type()->set_type_id(Ydb::Type::UINT64);

        TStringStream out;
        TResultSetPrinter printer(TResultSetPrinter::TSettings().SetOutput(&out));
        part.add_rows()->add_items()->set_uint64_value(101);
        printer.Print(NYdb::TResultSet(part));
        UNIT_ASSERT_STRING_CONTAINS(out.Str(), "order_id");
        UNIT_ASSERT_STRING_CONTAINS(out.Str(), "101");

        out.Clear();
        part.mutable_rows(0)->mutable_items(0)->set_uint64_value(102);
        printer.Print(NYdb::TResultSet(part));
        UNIT_ASSERT(!out.Str().Contains("order_id"));
        UNIT_ASSERT_STRING_CONTAINS(out.Str(), "102");

        // An empty trailing part must not leave a stray table frame.
        out.Clear();
        part.clear_rows();
        printer.Print(NYdb::TResultSet(part));
        UNIT_ASSERT(out.Empty());

        printer.Reset();
        printer.Print(NYdb::TResultSet(part));
        UNIT_ASSERT_STRING_CONTAINS(out.Str(), "order_id");
    }
}
