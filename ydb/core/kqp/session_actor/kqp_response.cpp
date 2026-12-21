#include "kqp_worker_common.h"

#include <ydb/library/yql/public/ydb_issue/ydb_status.h>

#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

namespace {

bool HasSchemeOrFatalIssues(const TIssue& issue) {
    if (issue.GetSeverity() == TSeverityIds::S_FATAL) {
        return true;
    }

    switch (issue.GetCode()) {
        case TIssuesIds::KIKIMR_SCHEME_MISMATCH:
        case TIssuesIds::KIKIMR_SCHEME_ERROR:
            return true;
    }

    for (auto& subIssue : issue.GetSubIssues()) {
        if (HasSchemeOrFatalIssues(*subIssue)) {
            return true;
        }
    }

    return false;
}

} // namespace

TMaybe<Ydb::StatusIds::StatusCode> GetYdbStatus(const TIssue& issue) {
    return GetYdbStatusForIssue(issue.GetCode(), issue.GetSeverity());
}

Ydb::StatusIds::StatusCode GetYdbStatus(const NYql::NCommon::TOperationResult& queryResult) {
    if (queryResult.Success()) {
        return Ydb::StatusIds::SUCCESS;
    }
    return GetYdbStatus(queryResult.Issues());
}

Ydb::StatusIds::StatusCode GetYdbStatus(const TIssues& issues) {
    return ResolveYdbIssues(issues).Status;
}

void AddQueryIssues(NKikimrKqp::TQueryResponse& response, const TIssues& issues) {
    for (auto& issue : issues) {
        IssueToMessage(issue, response.AddQueryIssues());
    }
}

bool HasSchemeOrFatalIssues(const TIssues& issues) {
    for (auto& issue : issues) {
        if (HasSchemeOrFatalIssues(issue)) {
            return true;
        }
    }

    return false;
}

} // namespace NKqp
} // namespace NKikimr
