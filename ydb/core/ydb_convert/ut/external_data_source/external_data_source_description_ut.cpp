#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/ydb_convert/external_data_source_description.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NKikimr {
namespace {

void CheckInstallationLiteral(const TString& query, const TString& installation) {
    TString formatted;
    NYql::TIssues issues;
    UNIT_ASSERT_C(NYdb::NDump::Format(query, formatted, issues), issues.ToString());

    const TStringBuf prefix = "INSTALLATION = '";
    const auto property = query.find(prefix);
    UNIT_ASSERT(property != TString::npos);
    const TStringBuf literal = TStringBuf(query).SubStr(property + prefix.size());
    TStringStream decoded;
    size_t readBytes = 0;
    const auto status = NYql::UnescapeArbitraryAtom(literal, '\'', &decoded, &readBytes);
    UNIT_ASSERT(status == NYql::EUnescapeResult::OK);
    UNIT_ASSERT_VALUES_EQUAL(decoded.Str(), installation);
}

void CheckInstallationRoundTrip(const TString& installation) {
    NKikimrSchemeOp::TExternalDataSourceDescription scheme;
    scheme.SetSourceType("ObjectStorage");
    scheme.SetLocation("https://storage.example.net/bucket");
    scheme.SetInstallation(installation);
    scheme.MutableAuth()->MutableNone();
    NKikimrSchemeOp::TDirEntry entry;
    entry.SetName("source");
    entry.SetPathType(NKikimrSchemeOp::EPathTypeExternalDataSource);

    Ydb::Table::DescribeExternalDataSourceResult description;
    FillExternalDataSourceDescription(description, scheme, entry);
    UNIT_ASSERT(description.properties().contains("INSTALLATION"));
    UNIT_ASSERT_VALUES_EQUAL(description.properties().at("INSTALLATION"), installation);

    auto query = NYdb::NDump::BuildCreateExternalDataSourceQuery(description, "/Old");
    CheckInstallationLiteral(query, installation);
    NYql::TIssues issues;
    UNIT_ASSERT_C(NYdb::NDump::RewriteCreateExternalDataSourceQuery(query, "/New", "/New/source", issues), issues.ToString());
    UNIT_ASSERT_STRING_CONTAINS(query, "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `/New/source`");
    CheckInstallationLiteral(query, installation);
}

} // namespace

Y_UNIT_TEST_SUITE(ExternalDataSourceDescription) {
    Y_UNIT_TEST(InstallationSurvivesExportAndRestoreQuery) {
        CheckInstallationRoundTrip("cloud-installation");
    }

    Y_UNIT_TEST(InstallationSpecialCharactersSurviveExportAndRestoreQuery) {
        for (const TString& installation : {
            TString("cloud'west"), TString(R"(cloud\west)"), TString("cloud\"west"),
            TString("cloud\nwest\t"), TString("cloud\001Z"), TString("cloud\007Z"), TString("облако"),
        }) {
            CheckInstallationRoundTrip(installation);
        }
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
