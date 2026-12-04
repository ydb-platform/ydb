#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_table_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/stream/str.h>

namespace NYdb::NDump {
namespace {

void AssertValidSql(const TString& query) {
    TString formatted;
    NYql::TIssues issues;
    UNIT_ASSERT_C(Format(query, formatted, issues), issues.ToString());
}

void AssertPropertyRoundTrip(const TString& value) {
    Ydb::Table::DescribeExternalDataSourceResult description;
    description.mutable_self()->set_name("source");
    description.set_source_type("PostgreSQL");
    description.set_location("localhost:5432");
    (*description.mutable_properties())["DATABASE_NAME"] = value;

    const auto query = BuildCreateExternalDataSourceQuery(description, "/Root");
    AssertValidSql(query);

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

TString ReadSetting(const TString& query, TStringBuf name) {
    TString value;
    NYql::TIssues issues;
    UNIT_ASSERT_C(GetQueryStringValue(query, name, value, issues), issues.ToString());
    return value;
}

} // namespace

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
            AssertPropertyRoundTrip(value);
        }
    }

    Y_UNIT_TEST(ControlBytesRoundTrip) {
        for (ui32 byte = 0; byte < 32; ++byte) {
            for (const TStringBuf suffix : {"", "Z", "0", "7", "8", "F"}) {
                TString value = "prefix";
                value += static_cast<char>(byte);
                value += suffix;
                AssertPropertyRoundTrip(value);
            }
        }
    }

    Y_UNIT_TEST(SecretNamesAndPathsSurviveRestore) {
        for (const TStringBuf name : {"plain", "a\"b", "a'b", R"(a\b)", R"(a\1b)", R"(a\'"b)"}) {
            for (const bool schemaSecret : {false, true}) {
                const TString setting = schemaSecret ? "PASSWORD_SECRET_PATH" : "PASSWORD_SECRET_NAME";
                const TString secret = (schemaSecret ? TString("/Root/") : TString()) + name;
                Ydb::Table::DescribeExternalDataSourceResult description;
                description.mutable_self()->set_name("source");
                description.set_source_type("PostgreSQL");
                description.set_location("localhost:5432");
                auto& properties = *description.mutable_properties();
                properties["AUTH_METHOD"] = "BASIC";
                properties["LOGIN"] = "login";
                properties[setting] = secret;

                for (const TString& root : {TString("/Root"), TString("/Restored")}) {
                    auto query = BuildCreateExternalDataSourceQuery(description, "/Root");
                    AssertValidSql(query);
                    NYql::TIssues issues;
                    auto secrets = GetSecretSettings(query, &issues);
                    UNIT_ASSERT_C(issues.Empty(), issues.ToString());
                    UNIT_ASSERT_VALUES_EQUAL(secrets.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(secrets.front().Value, secret);

                    UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, root, root + "/source", issues), issues.ToString());
                    AssertValidSql(query);
                    const TString expected = schemaSecret ? root + "/" + name : TString(name);
                    UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, setting), expected);
                    UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "LOGIN"), "login");
                    secrets = GetSecretSettings(query, &issues);
                    UNIT_ASSERT_C(issues.Empty(), issues.ToString());
                    UNIT_ASSERT_VALUES_EQUAL(secrets.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(secrets.front().Value, expected);
                }
            }
        }
    }

    Y_UNIT_TEST(ExternalTableDataSourcePathSurvivesRestore) {
        for (const TStringBuf name : {"plain", "a\"b", "a'b", R"(a\b)", R"(a\1b)", R"(a\'"b)"}) {
            Ydb::Table::DescribeExternalTableResult description;
            description.mutable_self()->set_name("table");
            description.set_data_source_path(TString("/Root/") + name);
            description.set_location("data/");
            auto* column = description.add_columns();
            column->set_name("key");
            column->mutable_type()->set_type_id(Ydb::Type::UINT64);
            for (const TString& root : {TString("/Root"), TString("/Restored")}) {
                auto query = BuildCreateExternalTableQuery("/Root", "/Root", description);
                AssertValidSql(query);
                NYql::TIssues issues;
                UNIT_ASSERT_C(RewriteCreateExternalTableQuery(query, root, root + "/table", issues), issues.ToString());
                AssertValidSql(query);
                UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "DATA_SOURCE"), root + "/" + name);
                UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "LOCATION"), "data/");
            }
        }
    }

    Y_UNIT_TEST(ReadLegacyUnescapedDoubleQuotes) {
        TString sourceQuery = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'PostgreSQL',
  LOCATION = 'localhost:5432',
  AUTH_METHOD = 'BASIC',
  LOGIN = 'login',
  PASSWORD_SECRET_NAME = 'a"b'
);)";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(sourceQuery, "/New", "/New/source", issues), issues.ToString());
        AssertValidSql(sourceQuery);
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(sourceQuery, "PASSWORD_SECRET_NAME"), "a\"b");

        TString tableQuery = R"(-- database: "/Root"
-- backup root: "/Root"
CREATE EXTERNAL TABLE IF NOT EXISTS `table` (key Uint64 NOT NULL)
WITH (
  DATA_SOURCE = '/Root/a"b',
  LOCATION = 'data/'
);)";
        UNIT_ASSERT_C(RewriteCreateExternalTableQuery(tableQuery, "/New", "/New/table", issues), issues.ToString());
        AssertValidSql(tableQuery);
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(tableQuery, "DATA_SOURCE"), "/New/a\"b");
    }

    Y_UNIT_TEST(MalformedSecretLiteralIsReported) {
        for (const TStringBuf literal : {R"('\1Z')", R"('\xZZ')", "'unterminated", "'token' garbage"}) {
            TString query = TString("PASSWORD_SECRET_NAME = ") + literal;
            NYql::TIssues issues;
            UNIT_ASSERT(!RewriteQuerySecretsNoCheck(query, "/New", issues));
            UNIT_ASSERT(!issues.Empty());
        }
    }

    Y_UNIT_TEST(SecretRewriteFailureIsReported) {
        TString query = "";
        TVector<TSecretSetting> secrets = {{"PASSWORD_SECRET_NAME", "token"}};
        NYql::TIssues issues;
        UNIT_ASSERT(!RewriteQuerySecrets(query, secrets, issues));
        UNIT_ASSERT(!issues.Empty());
    }
}

} // namespace NYdb::NDump
