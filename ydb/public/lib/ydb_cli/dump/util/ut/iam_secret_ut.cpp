#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(ExternalDataSourceIamSecrets) {
    Y_UNIT_TEST(RewriteInitialTokenPath) {
        TString query = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'Ydb',
  LOCATION = 'localhost:2135',
  AUTH_METHOD = 'IAM',
  INITIAL_TOKEN_SECRET_PATH = '/Root/token'
);)";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_PATH = '/New/token'");
    }

    Y_UNIT_TEST(KeepInitialTokenName) {
        TString query = R"(-- database: "/Root"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'Ydb',
  LOCATION = 'localhost:2135',
  INITIAL_TOKEN_SECRET_NAME = 'token',
  AUTH_METHOD = 'IAM'
);)";
        const auto secrets = GetSecretSettings(query);
        UNIT_ASSERT_VALUES_EQUAL(secrets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secrets.front().Name, "INITIAL_TOKEN_SECRET_NAME");
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_NAME = 'token'");
    }
}

} // namespace NYdb::NDump
