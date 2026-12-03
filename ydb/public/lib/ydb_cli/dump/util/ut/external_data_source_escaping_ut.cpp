#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(ExternalDataSourceDumpEscaping) {
    Y_UNIT_TEST(PropertyValuesRoundTrip) {
        for (const TString& value : {
            TString("team's_db"),
            TString(R"(dir\name\)"),
            TString("quoted \"database\""),
            TString("line\nwith\ttab\rand return"),
            TString("база данных"),
            TString(),
        }) {
            Ydb::Table::DescribeExternalDataSourceResult description;
            description.mutable_self()->set_name("source");
            description.set_source_type("PostgreSQL");
            description.set_location("localhost:5432");
            (*description.mutable_properties())["DATABASE_NAME"] = value;

            const auto query = BuildCreateExternalDataSourceQuery(description, "/Root");
            TString formatted;
            NYql::TIssues issues;
            UNIT_ASSERT_C(Format(query, formatted, issues), issues.ToString());

            const TStringBuf prefix = "DATABASE_NAME = ";
            const auto property = query.find(prefix);
            UNIT_ASSERT(property != TString::npos);
            const auto start = property + prefix.size();
            const auto end = query.find('\n', start);
            UNIT_ASSERT(end != TString::npos);
            const TStringBuf literal(query.data() + start, end - start);
            UNIT_ASSERT(literal.StartsWith('\''));

            TStringStream restored;
            size_t readBytes = 0;
            const auto status = NYql::UnescapeArbitraryAtom(literal.SubStr(1), '\'', &restored, &readBytes);
            UNIT_ASSERT(status == NYql::EUnescapeResult::OK);
            UNIT_ASSERT_VALUES_EQUAL(readBytes, literal.size() - 1);
            UNIT_ASSERT_VALUES_EQUAL(restored.Str(), value);
        }
    }
}

} // namespace NYdb::NDump
