#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/events.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NWorkloadManager {

Y_UNIT_TEST_SUITE(WorkloadManagerHelpers) {
    Y_UNIT_TEST(AdmissionWithGroupedSpaceErrors) {
        using EResult = TEvContinueRequest::EAdmissionResult;
        const auto check = [](const NYql::TIssues& issues, EResult expected) {
            const TEvContinueRequest response(1, Ydb::StatusIds::UNAVAILABLE, "pool", {},
                GroupIssues(issues, "Failed to start request"));
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(response.GetAdmissionResult()), static_cast<ui32>(expected),
                response.Issues.ToOneLineString());
        };

        NYql::TIssue error("Internal error");
        error.SetCode(NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR, NYql::TSeverityIds::S_ERROR);
        NYql::TIssue info("Query compilation details");
        info.SetCode(0, NYql::TSeverityIds::S_INFO);
        NYql::TIssue warning("Query warning");
        warning.SetCode(0, NYql::TSeverityIds::S_WARNING);
        NYql::TIssue quota("Quota exceeded");
        quota.SetCode(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED, NYql::TSeverityIds::S_ERROR);
        for (auto code : {NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED,
                          NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED,
                          NYql::TIssuesIds::KIKIMR_DISK_GROUP_OUT_OF_SPACE}) {
            NYql::TIssue space("Disk space exhausted");
            space.SetCode(code, NYql::TSeverityIds::S_ERROR);
            if (code == NYql::TIssuesIds::KIKIMR_DISK_GROUP_OUT_OF_SPACE) {
                auto detail = MakeIntrusive<NYql::TIssue>("Out of space");
                detail->SetCode(NYql::TIssuesIds::KIKIMR_OVERLOADED, NYql::TSeverityIds::S_ERROR);
                space.AddSubIssue(std::move(detail));
            }
            check({space, error}, EResult::Reject);
            check({error, space}, EResult::Reject);
            check({space, NYql::TIssue("Another error")}, EResult::Reject);
            check({info, space}, EResult::ContinueInPool);
            check({space, warning}, EResult::ContinueInPool);
            check({space, quota}, EResult::ContinueInPool);
        }
    }

    Y_UNIT_TEST(IsServerlessDatabaseId) {
        UNIT_ASSERT(IsServerlessDatabaseId("72075186224037888:5:/Root/serverless"));
        UNIT_ASSERT(IsServerlessDatabaseId("1:2:/Root/a:b"));

        UNIT_ASSERT(!IsServerlessDatabaseId("/Root/dedicated"));
        UNIT_ASSERT(!IsServerlessDatabaseId("/Root"));
        UNIT_ASSERT(!IsServerlessDatabaseId("/Root/a:b"));
        UNIT_ASSERT(!IsServerlessDatabaseId("Root/db"));
        UNIT_ASSERT(!IsServerlessDatabaseId("1:2:"));
        UNIT_ASSERT(!IsServerlessDatabaseId(""));
    }
}

}   // namespace NKikimr::NWorkloadManager
