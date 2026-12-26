#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/public/issue/yql_issue.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(ViewDump) {
    Y_UNIT_TEST(ComputedTablePathNeedsManualReviewBeforeMovingTheView) {
        NYql::TIssues issues;
        const auto query = BuildCreateViewQuery("recent", "/Root/recent", R"(
            $source = "/Root/archive/" || "orders";
            SELECT * FROM $source;
        )", "/Root", "/Root", issues);

        UNIT_ASSERT_STRING_CONTAINS(query, "CREATE VIEW IF NOT EXISTS");
        UNIT_ASSERT_STRING_CONTAINS(query, "$source");
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        const auto& warning = issues.back();
        UNIT_ASSERT(warning.Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(warning.GetMessage(), "/Root/recent");
        UNIT_ASSERT_STRING_CONTAINS(warning.GetMessage(), "cannot be guaranteed");
        UNIT_ASSERT_VALUES_EQUAL(warning.GetSubIssues().size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(warning.GetSubIssues().front()->GetMessage(), "source");
    }

    Y_UNIT_TEST(RestoreViewWithReferencesOutsideTheDumpedDirectory) {
        NYql::TIssues issues;
        auto query = BuildCreateViewQuery("activity", "/Root/shop/reports/activity", R"(
            PRAGMA TablePathPrefix = '/Root/shop/reports';
            SELECT id FROM `../orders`
            UNION ALL
            SELECT id FROM `/Root/shop/returns`;
        )", "/Root", "/Root/shop/reports", issues);
        UNIT_ASSERT_C(!query.empty() && issues.Empty(), issues.ToString());

        // The reports directory moved along with its siblings. Only the absolute reference changes.
        UNIT_ASSERT_C(RewriteCreateViewQuery(query, "/Root/copy/reports", false, "/Root/copy/reports/activity", issues),
            issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "TablePathPrefix = '/Root/copy/reports'");
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Root/copy/reports/activity`");
        UNIT_ASSERT_STRING_CONTAINS(query, "`../orders`");
        UNIT_ASSERT_STRING_CONTAINS(query, "`/Root/copy/returns`");
        UNIT_ASSERT(!query.Contains("/Root/shop/"));
    }
}

} // namespace NYdb::NDump
