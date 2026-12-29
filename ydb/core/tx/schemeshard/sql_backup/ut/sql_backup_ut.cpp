#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/sql_backup/impl/factory.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/ptr.h>

namespace NKikimr::NSchemeShard::NSqlBackup {

Y_UNIT_TEST_SUITE(TSqlBackupProvider) {
    Y_UNIT_TEST(ViewRoundTripChangesDatabaseAndName) {
        THolder<IProvider> provider(CreateProvider());
        NKikimrScheme::TEvDescribeSchemeResult describe;
        describe.SetPath("/Root/OriginalView");
        auto& path = *describe.MutablePathDescription();
        path.MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeView);
        path.MutableViewDescription()->SetName("OriginalView");
        path.MutableViewDescription()->SetQueryText("SELECT * FROM `/Root/Table`");

        TString query;
        TString error;
        UNIT_ASSERT_C(provider->BuildScheme(describe, query, "/Root", error), error);
        UNIT_ASSERT_STRING_CONTAINS(query, "OriginalView");

        TString sourcePath;
        NYql::TIssues issues;
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/Restored", "/Restored/NewView", sourcePath, issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "/Restored/NewView");
        UNIT_ASSERT_STRING_CONTAINS(query, "/Restored/Table");
        UNIT_ASSERT(!query.Contains("/Root/Table"));
    }

    Y_UNIT_TEST(ExternalTableKeepsOriginalSourceForMapping) {
        THolder<IProvider> provider(CreateProvider());
        TString query = R"(
            -- database: "/Root"
            CREATE EXTERNAL TABLE IF NOT EXISTS `table` (key Uint64) WITH (
                DATA_SOURCE = '/Root/dir/source',
                LOCATION = 'bucket'
            );
        )";
        TString sourcePath;
        NYql::TIssues issues;
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/New", "/New/moved/table", sourcePath, issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(sourcePath, "/Root/dir/source");
        UNIT_ASSERT_STRING_CONTAINS(query, "/New/dir/source");
    }

    Y_UNIT_TEST(ExternalDataSourceSecretPaths) {
        THolder<IProvider> provider(CreateProvider());
        NKikimrScheme::TEvDescribeSchemeResult describe;
        describe.SetPath("/Root/dir/source");
        auto& path = *describe.MutablePathDescription();
        path.MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExternalDataSource);
        path.MutableSelf()->SetName("source");
        auto& source = *path.MutableExternalDataSourceDescription();
        source.SetSourceType("ObjectStorage");
        source.SetLocation("/Root/dir/bucket");
        auto& aws = *source.MutableAuth()->MutableAws();
        aws.SetAwsAccessKeyIdSecretName("/Root/dir/keys/id");
        aws.SetAwsSecretAccessKeySecretName("/Root/dir_shared/key");

        TString query, error, sourcePath;
        NYql::TIssues issues;
        UNIT_ASSERT_C(provider->BuildScheme(describe, query, "/Root", error), error);
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/New", "/New/moved/renamed", sourcePath, issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(sourcePath, "/Root/dir/source");
        UNIT_ASSERT_STRING_CONTAINS(query, "/New/moved/keys/id");
        UNIT_ASSERT_STRING_CONTAINS(query, "/New/dir_shared/key");
        UNIT_ASSERT_STRING_CONTAINS(query, "/Root/dir/bucket");

        source.MutableAuth()->MutableIam()->SetInitialTokenSecretName("/Root/dir/token");
        UNIT_ASSERT_C(provider->BuildScheme(describe, query, "/Root", error), error);
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/New", "/New/moved/renamed", sourcePath, issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "/New/moved/token");
    }

    Y_UNIT_TEST(LegacyExternalDataSource) {
        THolder<IProvider> provider(CreateProvider());
        TString query = R"(
            -- database: "/Root"
            CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `source`
            WITH (
                TOKEN_SECRET_NAME = 'legacy_name'
            );
        )";
        TString sourcePath;
        NYql::TIssues issues;
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/New", "/New/source", sourcePath, issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(sourcePath, "source");
        UNIT_ASSERT_STRING_CONTAINS(query, "TOKEN_SECRET_NAME = 'legacy_name'");
    }

    Y_UNIT_TEST(InvalidSqlReturnsIssues) {
        THolder<IProvider> provider(CreateProvider());
        TString query = "CREATE VIEW this is not valid SQL";
        TString sourcePath;
        NYql::TIssues issues;
        UNIT_ASSERT(!provider->RewriteCreateQuery(query, "/Root", "/Root/View", sourcePath, issues));
        UNIT_ASSERT(!issues.Empty());
    }

    Y_UNIT_TEST(NonSqlObjectIsRejected) {
        THolder<IProvider> provider(CreateProvider());
        NKikimrScheme::TEvDescribeSchemeResult describe;
        describe.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeTable);

        TString query;
        TString error;
        UNIT_ASSERT(!provider->BuildScheme(describe, query, "/Root", error));
        UNIT_ASSERT_STRING_CONTAINS(error, "unsupported SQL object path type");
    }
}

} // namespace NKikimr::NSchemeShard::NSqlBackup
