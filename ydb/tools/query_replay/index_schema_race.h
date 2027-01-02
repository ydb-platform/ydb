#pragma once

#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NQueryReplay {

inline bool IsIndexSchemaRace(Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues) {
    if (status != Ydb::StatusIds::SCHEME_ERROR) {
        return false;
    }

    // Type annotation wraps the index error. Never hide a separate error in the same query.
    bool found = false;
    bool otherError = false;
    for (const auto& root : issues) {
        NYql::WalkThroughIssues(root, /*leafOnly=*/true, [&](const NYql::TIssue& issue, ui16) {
            if (issue.GetSeverity() == NYql::TSeverityIds::S_WARNING || issue.GetSeverity() == NYql::TSeverityIds::S_INFO) {
                return;
            }

            TStringBuf message = issue.GetMessage();
            if (issue.GetCode() == NYql::TIssuesIds::KIKIMR_SCHEME_ERROR &&
                message.SkipPrefix("Index was concurrently dropped or its scheme changed during query compilation") &&
                (message.empty() || message.StartsWith(", index name: "))) {
                found = true;
            } else {
                otherError = true;
            }
        });
    }
    return found && !otherError;
}

} // namespace NQueryReplay
