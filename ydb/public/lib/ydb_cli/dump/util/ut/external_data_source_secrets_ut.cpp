#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(ExternalDataSourceDumpSecrets) {
    Y_UNIT_TEST(RewriteInitialTokenSecretPath) {
        TString query = R"(-- database: "/Old"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'Ydb',
  LOCATION = 'localhost:2135',
  DATABASE_NAME = '/Remote',
  AUTH_METHOD = 'IAM',
  INITIAL_TOKEN_SECRET_PATH = '/Old/secrets/token',
  SERVICE_ACCOUNT_ID = 'service-account',
  RESOURCE_ID = 'resource'
);)";

        NYql::TIssues issues;
        const auto secrets = GetSecretSettings(query, issues);
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(secrets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secrets.front().Name, "INITIAL_TOKEN_SECRET_PATH");
        UNIT_ASSERT_VALUES_EQUAL(secrets.front().Value, "/Old/secrets/token");

        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `/New/source`");
        const auto restoredSecrets = GetSecretSettings(query, issues);
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(restoredSecrets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(restoredSecrets.front().Value, "/New/secrets/token");
        UNIT_ASSERT_STRING_CONTAINS(query, "SERVICE_ACCOUNT_ID = 'service-account'");
        UNIT_ASSERT_STRING_CONTAINS(query, "RESOURCE_ID = 'resource'");

        TString formatted;
        UNIT_ASSERT_C(Format(query, formatted, issues), issues.ToString());
    }

    Y_UNIT_TEST(TransferLambdaIsNotAnInitialTokenSetting) {
        TString query = R"(-- database: "/Old"
$lambda = ($row) -> {
    RETURN @@
INITIAL_TOKEN_SECRET_PATH = '/Old/token'
@@;
};
CREATE TRANSFER `tr` FROM `src` TO `dst` USING $lambda
WITH (CONNECTION_STRING = 'grpc://localhost:2135');)";
        const TString original = query;
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteQuerySecretsNoCheck(query, "/New", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(query, original);
    }

    Y_UNIT_TEST(OnlyRewriteInitialTokenInWithClause) {
        TString query = R"(-- database: "/Old"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source` WITH (
  DATABASE_NAME = @@
INITIAL_TOKEN_SECRET_PATH = '/Old/token'
@@,
  LOGIN = 'имя', INITIAL_TOKEN_SECRET_PATH = '/Old/token'
);)";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "@@\nINITIAL_TOKEN_SECRET_PATH = '/Old/token'\n@@");
        UNIT_ASSERT_STRING_CONTAINS(query, "LOGIN = 'имя', INITIAL_TOKEN_SECRET_PATH = '/New/token'");
    }

    Y_UNIT_TEST(RejectNonLiteralInitialToken) {
        TString query = R"(CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source` WITH (
  INITIAL_TOKEN_SECRET_PATH = 123
);)";
        NYql::TIssues issues;
        UNIT_ASSERT(!RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues));
        UNIT_ASSERT(!issues.Empty());
    }

    Y_UNIT_TEST(InitialTokenPathWithSpaces) {
        for (const TString& root : {TString("/Old"), TString("/New")}) {
            TString query = R"(-- database: "/Old"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source` WITH (
  INITIAL_TOKEN_SECRET_PATH = '/Old/my token'
);)";
            NYql::TIssues issues;
            UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, root, root + "/source", issues), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_PATH = '" + root + "/my token'");
        }
    }

    Y_UNIT_TEST(PreserveNamesAndPathsOutsideSourceDatabase) {
        TVector<TSecretSetting> secrets = {
            {"TOKEN_SECRET_NAME", "token"},
            {"INITIAL_TOKEN_SECRET_PATH", "/Old2/secrets/token"},
        };
        RewriteSecretSettings(secrets, "/Old", "/New", "/New");
        UNIT_ASSERT_VALUES_EQUAL(secrets[0].Value, "token");
        UNIT_ASSERT_VALUES_EQUAL(secrets[1].Value, "/Old2/secrets/token");
    }

    Y_UNIT_TEST(RestoreOutsideDriverDatabaseUsesDestinationRoot) {
        for (const TString& database : {TString("/"), TString("/New")}) {
            TVector<TSecretSetting> secrets = {{"INITIAL_TOKEN_SECRET_PATH", "/Old/secrets/token"}};
            RewriteSecretSettings(secrets, "/Old", "/New2", database);
            UNIT_ASSERT_VALUES_EQUAL(secrets.front().Value, "/New2/secrets/token");
        }
    }

    Y_UNIT_TEST(PreserveInitialTokenSecretName) {
        TString query = R"(-- database: "/Old"
CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
WITH (
  SOURCE_TYPE = 'Ydb',
  LOCATION = 'localhost:2135',
  DATABASE_NAME = '/Remote',
  AUTH_METHOD = 'IAM',
  SERVICE_ACCOUNT_ID = 'service-account',
  RESOURCE_ID = 'resource',
  INITIAL_TOKEN_SECRET_NAME = 'token'
);)";

        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_NAME = 'token'");
    }
}

} // namespace NYdb::NDump
