#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_table_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NYdb::NDump {
namespace {

void AssertValidSql(const TString& query) {
    TString formatted;
    NYql::TIssues issues;
    UNIT_ASSERT_C(Format(query, formatted, issues), issues.ToString());
}

TString ReadSetting(const TString& query, TStringBuf name) {
    NYql::TIssues issues;
    const auto settings = GetQueryStringSettings(query, {TString(name)}, issues);
    UNIT_ASSERT_C(issues.Empty(), issues.ToString());
    UNIT_ASSERT_VALUES_EQUAL(settings.size(), 1);
    return settings.front().Value;
}

void AssertPropertyRoundTrip(const TString& value) {
    Ydb::Table::DescribeExternalDataSourceResult description;
    description.mutable_self()->set_name("src`name");
    description.set_source_type("PostgreSQL");
    description.set_location("localhost:5432");
    (*description.mutable_properties())["DATABASE_NAME"] = value;

    auto query = BuildCreateExternalDataSourceQuery(description, "/Root");
    AssertValidSql(query);
    NYql::TIssues issues;
    UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
    AssertValidSql(query);
    UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "DATABASE_NAME"), value);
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
        for (const TStringBuf name : {"plain", "a\"b", "a'b", R"(a\b)", R"(a\1b)", R"(a\x62)", R"(a\'b)", R"(a\'"b)"}) {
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
        for (const TStringBuf name : {"plain", "a\"b", "a'b", R"(a\b)", R"(a\1b)", R"(a\x62)", R"(a\'b)", R"(a\'"b)"}) {
            Ydb::Table::DescribeExternalTableResult description;
            description.mutable_self()->set_name("table`name");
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

    Y_UNIT_TEST(KeepPrintableValuesCompatibleWithOlderRestore) {
        UNIT_ASSERT_VALUES_EQUAL(KeyValueToString("DATA_SOURCE", R"(/Root/a"b)"), R"(  DATA_SOURCE = '/Root/a"b')");
        UNIT_ASSERT_VALUES_EQUAL(KeyValueToString("PASSWORD_SECRET_NAME", "токен"), "  PASSWORD_SECRET_NAME = 'токен'");
        UNIT_ASSERT_VALUES_EQUAL(KeyValueToString("DATA_SOURCE", R"(/Root/a\x62)"), R"(  DATA_SOURCE = '/Root/a\x5Cx62')");
        UNIT_ASSERT_VALUES_EQUAL(KeyValueToString("TOKEN_SECRET_PATH", R"(/Root/a\b)"), R"(  TOKEN_SECRET_PATH = '/Root/a\x5Cb')");
        AssertPropertyRoundTrip(R"(a\"b)");
    }

    Y_UNIT_TEST(RewriteLegacyObjectNamesBeforeParsingSettings) {
        TString source = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `a`b`
WITH (SOURCE_TYPE = 'Ydb', LOCATION = 'localhost:2135', DATABASE_NAME = '/Remote', TOKEN_SECRET_PATH = '/Root/token');)";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(source, "/New", R"(/New/a\b)", issues), issues.ToString());
        AssertValidSql(source);
        UNIT_ASSERT_STRING_CONTAINS(source, R"(IF NOT EXISTS `/New/a\\b`)");
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(source, "TOKEN_SECRET_PATH"), "/New/token");

        TString table = R"(-- database: "/Root"
CREATE EXTERNAL TABLE IF NOT EXISTS `a`b` (key Uint64 NOT NULL)
WITH (DATA_SOURCE = '/Root/source', LOCATION = 'data/');)";
        UNIT_ASSERT_C(RewriteCreateExternalTableQuery(table, "/New", "/New/a`b", issues), issues.ToString());
        AssertValidSql(table);
        UNIT_ASSERT_STRING_CONTAINS(table, "IF NOT EXISTS `/New/a``b`");
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(table, "DATA_SOURCE"), "/New/source");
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

    Y_UNIT_TEST(RejectAmbiguousLegacyReferences) {
        TString table = R"(-- database: "/Root"
CREATE EXTERNAL TABLE IF NOT EXISTS `table` (key Uint64 NOT NULL)
WITH (DATA_SOURCE = '/Root/a\x62', LOCATION = 'data/');)";
        NYql::TIssues tableIssues;
        UNIT_ASSERT(!RewriteCreateExternalTableQuery(table, "/New", "/New/table", tableIssues));
        UNIT_ASSERT_STRING_CONTAINS(tableIssues.ToString(), "Ambiguous escape in DATA_SOURCE");

        TString source = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (SOURCE_TYPE = 'PostgreSQL', LOCATION = 'localhost:5432', PASSWORD_SECRET_PATH = '/Root/a\'b');)";
        NYql::TIssues sourceIssues;
        UNIT_ASSERT(!RewriteCreateExternalDataSourceQuery(source, "/New", "/New/source", sourceIssues));
        UNIT_ASSERT_STRING_CONTAINS(sourceIssues.ToString(), "Ambiguous escape in PASSWORD_SECRET_PATH");
    }

    Y_UNIT_TEST(RejectAmbiguousLegacyIamReferences) {
        for (const TString& key : {TString("INITIAL_TOKEN_SECRET_PATH"), TString("INITIAL_TOKEN_SECRET_NAME")}) {
            const TString value = key.EndsWith("_PATH") ? R"(/Root/a\x62)" : R"(a\x62)";
            TString query = TString("-- database: \"/Root\"\nCREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source` ")
                + "WITH (SOURCE_TYPE = 'Ydb', AUTH_METHOD = 'IAM', " + key + " = '" + value + "');";
            NYql::TIssues issues;
            UNIT_ASSERT(!RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues));
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), TString("Ambiguous escape in ") + key);
        }
    }

    Y_UNIT_TEST(MarkDumpsWithEscapedSettings) {
        Ydb::Table::DescribeExternalDataSourceResult description;
        description.mutable_self()->set_name("source");
        description.set_source_type("Ydb");
        description.set_location("localhost:2135");
        auto& props = *description.mutable_properties();
        props["AUTH_METHOD"] = "TOKEN";
        props["TOKEN_SECRET_PATH"] = "/Root/token";
        UNIT_ASSERT(BuildCreateExternalDataSourceQuery(description, "/Root").StartsWith("-- database:"));
        props["TOKEN_SECRET_PATH"] = R"(/Root/a\x62)";
        auto query = BuildCreateExternalDataSourceQuery(description, "/Root");
        UNIT_ASSERT(query.StartsWith("-- ydb dump settings: yql-v1\n"));
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "TOKEN_SECRET_PATH"), R"(/New/a\x62)");
    }

    Y_UNIT_TEST(IgnoreAssignmentsOutsideWithClause) {
        const TString query = R"(SELECT PASSWORD_SECRET_NAME = 'other' FROM `t`;
CREATE EXTERNAL DATA SOURCE `s` WITH (PASSWORD_SECRET_NAME = 'actual');)";
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "PASSWORD_SECRET_NAME"), "actual");
    }

    Y_UNIT_TEST(OnlyRewriteSettingsInWithClause) {
        TString query = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source` WITH (
    DATABASE_NAME = 'old
PASSWORD_SECRET_NAME = example
database',
    LOGIN = 'имя', AWS_ACCESS_KEY_ID_SECRET_PATH = '/Root/key with spaces', AWS_SECRET_ACCESS_KEY_SECRET_PATH = '/Root/secret'
);)";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/LongerRoot", "/LongerRoot/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "PASSWORD_SECRET_NAME = example");
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "AWS_ACCESS_KEY_ID_SECRET_PATH"), "/LongerRoot/key with spaces");
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "AWS_SECRET_ACCESS_KEY_SECRET_PATH"), "/LongerRoot/secret");
    }

    Y_UNIT_TEST(ExternalTablePropertiesRoundTrip) {
        Ydb::Table::DescribeExternalTableResult description;
        description.mutable_self()->set_name("table");
        description.set_data_source_path("/Root/source");
        description.set_location(R"(team's\folder)");
        (*description.mutable_content())["FORMAT"] = R"(["team's\\format"])";
        auto* column = description.add_columns();
        column->set_name("key");
        column->mutable_type()->set_type_id(Ydb::Type::UINT64);
        auto query = BuildCreateExternalTableQuery("/Root", "/Root", description);
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalTableQuery(query, "/New", "/New/table", issues), issues.ToString());
        AssertValidSql(query);
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "LOCATION"), R"(team's\folder)");
        UNIT_ASSERT_VALUES_EQUAL(ReadSetting(query, "FORMAT"), R"(team's\format)");
    }

    Y_UNIT_TEST(MalformedSecretLiteralIsReported) {
        for (const TStringBuf literal : {R"('\1Z')", R"('\xZZ')", "'unterminated", "'token' garbage"}) {
            TString query = TString("CREATE EXTERNAL DATA SOURCE `s` WITH (PASSWORD_SECRET_NAME = ") + literal + ");";
            NYql::TIssues issues;
            UNIT_ASSERT(!RewriteQuerySecretsNoCheck(query, "/New", issues));
            UNIT_ASSERT(!issues.Empty());
        }
    }

    Y_UNIT_TEST(SecretRewriteFailureIsReported) {
        TString query = "";
        TVector<TQueryStringSetting> secrets = {{"PASSWORD_SECRET_NAME", "token"}};
        NYql::TIssues issues;
        UNIT_ASSERT(!RewriteQuerySettings(query, secrets, issues));
        UNIT_ASSERT(!issues.Empty());
    }
}

} // namespace NYdb::NDump
