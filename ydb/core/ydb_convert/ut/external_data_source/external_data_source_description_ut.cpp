#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/ydb_convert/external_data_source_description.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(ExternalDataSourceDescription) {
    Y_UNIT_TEST(InstallationSurvivesExportAndRestoreQuery) {
        NKikimrSchemeOp::TExternalDataSourceDescription scheme;
        scheme.SetSourceType("ObjectStorage");
        scheme.SetLocation("https://storage.example.net/bucket");
        scheme.SetInstallation("cloud-installation");
        scheme.MutableAuth()->MutableNone();
        NKikimrSchemeOp::TDirEntry entry;
        entry.SetName("source");
        entry.SetPathType(NKikimrSchemeOp::EPathTypeExternalDataSource);

        Ydb::Table::DescribeExternalDataSourceResult description;
        FillExternalDataSourceDescription(description, scheme, entry);
        UNIT_ASSERT(description.properties().contains("INSTALLATION"));
        UNIT_ASSERT_VALUES_EQUAL(description.properties().at("INSTALLATION"), "cloud-installation");

        auto query = NYdb::NDump::BuildCreateExternalDataSourceQuery(description, "/Old");
        UNIT_ASSERT_STRING_CONTAINS(query, "INSTALLATION = 'cloud-installation'");
        NYql::TIssues issues;
        UNIT_ASSERT_C(NYdb::NDump::RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `/New/source`");
        UNIT_ASSERT_STRING_CONTAINS(query, "INSTALLATION = 'cloud-installation'");
    }

    Y_UNIT_TEST(EmptyInstallationIsOmitted) {
        for (const bool explicitEmpty : {false, true}) {
            NKikimrSchemeOp::TExternalDataSourceDescription scheme;
            if (explicitEmpty) {
                scheme.SetInstallation("");
            }
            Ydb::Table::DescribeExternalDataSourceResult description;
            FillExternalDataSourceDescription(description, scheme, NKikimrSchemeOp::TDirEntry());
            UNIT_ASSERT(!description.properties().contains("INSTALLATION"));
        }
    }
}

} // namespace NKikimr
