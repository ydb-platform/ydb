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

        NYql::TIssues issues;
        UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/Restored", "/Restored/NewView", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "/Restored/NewView");
        UNIT_ASSERT_STRING_CONTAINS(query, "/Restored/Table");
        UNIT_ASSERT(!query.Contains("/Root/Table"));
    }

    Y_UNIT_TEST(ExternalDataSourceRoundTripRewritesInitialTokenPath) {
        THolder<IProvider> provider(CreateProvider());
        for (const bool schemaSecret : {false, true}) {
            NKikimrScheme::TEvDescribeSchemeResult describe;
            describe.SetPath("/Old/source");
            auto& path = *describe.MutablePathDescription();
            path.MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExternalDataSource);
            path.MutableSelf()->SetName("source");
            auto& source = *path.MutableExternalDataSourceDescription();
            source.SetName("source");
            source.SetSourceType("Ydb");
            source.SetLocation("localhost:2135");
            (*source.MutableProperties()->MutableProperties())["database_name"] = "/Remote";
            auto& iam = *source.MutableAuth()->MutableIam();
            iam.SetServiceAccountId("service-account");
            iam.SetResourceId("resource");
            iam.SetInitialTokenSecretName(schemaSecret ? "/Old/secrets/token" : "token");

            TString query;
            TString error;
            UNIT_ASSERT_C(provider->BuildScheme(describe, query, "/Old", error), error);
            if (schemaSecret) {
                UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_PATH = '/Old/secrets/token'");
            } else {
                UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_NAME = 'token'");
            }

            NYql::TIssues issues;
            UNIT_ASSERT_C(provider->RewriteCreateQuery(query, "/New", "/New/source", issues), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(query, "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `/New/source`");
            UNIT_ASSERT_STRING_CONTAINS(query, "DATABASE_NAME = '/Remote'");
            if (schemaSecret) {
                UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_PATH = '/New/secrets/token'");
                UNIT_ASSERT(!query.Contains("/Old/secrets/token"));
            } else {
                UNIT_ASSERT_STRING_CONTAINS(query, "INITIAL_TOKEN_SECRET_NAME = 'token'");
            }
        }
    }

    Y_UNIT_TEST(InvalidSqlReturnsIssues) {
        THolder<IProvider> provider(CreateProvider());
        TString query = "CREATE VIEW this is not valid SQL";
        NYql::TIssues issues;
        UNIT_ASSERT(!provider->RewriteCreateQuery(query, "/Root", "/Root/View", issues));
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
