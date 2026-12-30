#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(AbsolutePathRewrite) {
    Y_UNIT_TEST(KeepRelativePosition) {
        UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/src/sub/t", "/src", "/dst"), "/dst/sub/t");
        UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/src/shared/t", "/src/a", "/dst/b"), "/dst/shared/t");
        UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/src", "/src", "/"), "/");
        UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/src/t", "/", "/dst"), "/dst/src/t");
        UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/src//t", "/src/", "/src"), "/src//t");
    }

    Y_UNIT_TEST(NormalizeSlashesAndLegacyBackupRoot) {
        NYql::TIssues issues;
        const auto path = RewriteAbsolutePath("/old//src/t", "old/src", "/new//copy/", "/old/", "/new", &issues);
        UNIT_ASSERT_VALUES_EQUAL(path, "/new/copy/t");
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
    }

    Y_UNIT_TEST(KeepPathsOutsideSourceDatabaseAndPathsWithDotSegments) {
        for (const auto* path : { "/old2/src/t", "/old/../t", "/old/src/./t", "/old/src/../t" }) {
            NYql::TIssues issues;
            UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath(path, "/old/src", "/new/dst", "/old", "/new", &issues), path);
            UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
            UNIT_ASSERT(issues.back().Severity == NYql::TSeverityIds::S_WARNING);
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), path);
        }
    }

    Y_UNIT_TEST(InvalidRootsLeaveReferenceUnchanged) {
        for (const auto* root : { "/new2/dst", "/new/../dst", "/new/a/./dst" }) {
            NYql::TIssues issues;
            UNIT_ASSERT_VALUES_EQUAL(RewriteAbsolutePath("/old/src/t", "/old/src", root, "/old", "/new", &issues), "/old/src/t");
            UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "restore root");
        }
    }
}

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

    Y_UNIT_TEST(RestoreViewIntoShallowerDirectory) {
        NYql::TIssues issues;
        auto query = BuildCreateViewQuery("v", "/old/a/b/v", "SELECT * FROM `/old/shared/t`", "/old", "/old/a/b", issues);
        UNIT_ASSERT_C(!query.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(query, "/new", "/new/copy", "/new/copy/v", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "`/new/shared/t`");
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT(issues.back().Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "skipped 1 path segment");
    }

    Y_UNIT_TEST(RestoreViewPrefixAtDatabaseRoot) {
        NYql::TIssues issues;
        auto query = BuildCreateViewQuery("v", "/old/a/b/v", R"(
            PRAGMA TablePathPrefix = '/old/shared';
            SELECT * FROM `t`;
        )", "/old", "/old/a/b", issues);
        UNIT_ASSERT_C(!query.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateViewQuery(query, "/new", /* restoreRootIsDatabase */ true, "/new/v", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(query, "TablePathPrefix = '/new/shared'");
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "skipped 2 path segments");
    }
}

} // namespace NYdb::NDump
