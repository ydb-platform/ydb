#include <ydb/public/lib/ydb_cli/common/csv_parser.h>

#include <library/cpp/string_utils/csv/csv.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NYdb::NConsoleClient {
namespace {

Y_UNIT_TEST_SUITE(CsvImport) {
    Y_UNIT_TEST(QuotedMultilineRecordAndNextRecord) {
        const TString csv = "1,\"first\nsecond \"\"quoted\"\"\nthird\"\n2,last";
        TStringInput input(csv);
        NCsvFormat::TLinesSplitter splitter(input);

        const auto first = splitter.ConsumeLine();
        const auto second = splitter.ConsumeLine();
        UNIT_ASSERT_VALUES_EQUAL(first, "1,\"first\nsecond \"\"quoted\"\"\nthird\"");
        UNIT_ASSERT_VALUES_EQUAL(second, "2,last");
        UNIT_ASSERT(splitter.ConsumeLine().empty());
    }

    Y_UNIT_TEST(NullMarkerAndErrorLocationInBatch) {
        const auto text = TTypeBuilder().Primitive(EPrimitiveType::Utf8).Build();
        const std::map<std::string, TType> types = {
            {"id", TTypeBuilder().Primitive(EPrimitiveType::Uint64).Build()},
            {"label", TTypeBuilder().Optional(text).Build()},
        };
        TCsvParser parser(TString("id,label"), ',', "NULL", &types);
        parser.BuildLineType();
        const std::vector<TString> lines = {"1,NULL", "2,", "3,text"};
        google::protobuf::Arena arena;
        const auto rows = parser.BuildListOnArena(lines, "batch.csv", &arena, 41);
        UNIT_ASSERT(rows.GetProto().items(0).items(1).has_null_flag_value());
        UNIT_ASSERT(rows.GetProto().items(1).items(1).has_text_value());
        UNIT_ASSERT(rows.GetProto().items(1).items(1).text_value().empty());
        UNIT_ASSERT_VALUES_EQUAL(rows.GetProto().items(2).items(1).text_value(), "text");
        const auto heapRows = parser.BuildList(lines, "batch.csv", 41);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetProto().SerializeAsString(), heapRows.GetProto().SerializeAsString());

        const std::vector<TString> bad = {"1,NULL", "2,", "bad,text"};
        const auto expected = "in line 43 in column `id` in file `batch.csv`";
        UNIT_ASSERT_EXCEPTION_CONTAINS(parser.BuildListOnArena(bad, "batch.csv", &arena, 41), TCsvParseException, expected);
        UNIT_ASSERT_EXCEPTION_CONTAINS(parser.BuildList(bad, "batch.csv", 41), TCsvParseException, expected);
    }
}

} // namespace
} // namespace NYdb::NConsoleClient
