#pragma once

#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/maybe.h>

namespace NYql {

struct TYdbIssueStatus {
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::GENERIC_ERROR;
    // A status can have several causes. Only report a code if it is unambiguous.
    TIssueCode Code = DEFAULT_ERROR;
};

TMaybe<Ydb::StatusIds::StatusCode> GetYdbStatusForIssue(TIssueCode code, ui32 severity);

TYdbIssueStatus ResolveYdbIssues(const TIssues& issues);
TYdbIssueStatus ResolveYdbIssues(const google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>& issues);

} // namespace NYql
