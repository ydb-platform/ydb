#include "base.h"

#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/library/yql/public/ydb_issue/ydb_status.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <util/string/cast.h>

namespace NKikimr::NGRpcService {
namespace {

TString AuditIssueName(NYql::TIssueCode code) {
    if (const auto& name = NYql::TIssuesIds::EIssueCode_Name(code); !name.empty()) {
        return TString(name);
    }
    if (const auto& name = NKikimrIssues::TIssuesIds::EIssueCode_Name(code); !name.empty()) {
        return TString(name);
    }
    if (const auto& name = Ydb::PersQueue::ErrorCode::ErrorCode_Name(code); !name.empty()) {
        return TString(name);
    }
    return "Issue " + ToString(code);
}

} // namespace

void TAuditIssue::Capture(const TMessages& issues) {
    const auto result = NYql::ResolveYdbIssues(issues);
    if (result.Code != NYql::DEFAULT_ERROR) {
        Code = result.Code;
    }
}

void TAuditIssue::AddReason(TAuditLogParts& parts, Ydb::StatusIds::StatusCode status, NYql::TIssueManager& manager) const {
    if (status == Ydb::StatusIds::SUCCESS) {
        return;
    }
    auto& reason = parts["reason"];
    if (!reason.empty()) {
        return;
    }

    // Free-form diagnostics can contain passwords, query parameters or rejected data rows.
    const auto code = Code != NYql::DEFAULT_ERROR ? Code : NYql::ResolveYdbIssues(manager.GetIssues()).Code;
    if (code != NYql::DEFAULT_ERROR) {
        reason = AuditIssueName(code);
    } else {
        reason = Ydb::StatusIds::StatusCode_IsValid(status)
            ? TString(Ydb::StatusIds::StatusCode_Name(status))
            : ToString(static_cast<int>(status));
    }
}

void IRequestProxyCtx::CountRequestPaths() const {
    if (const auto database = GetPeerMetaValues(NYdb::YDB_DATABASE_HEADER)) {
        CountDatabasePath(CGIUnescapeRet(*database));
    }
    CountRequestBodyPaths();
}

void IRequestProxyCtx::CountDatabasePath(TStringBuf path) const {
    if (!RelativeDatabaseCounted_ && !path.empty() && !path.StartsWith('/')) {
        if (auto* counters = GetRequestCounters()) {
            counters->CountRelativeDatabase();
            RelativeDatabaseCounted_ = true;
        }
    }
}

void IRequestProxyCtx::CountResourcePath(TStringBuf path) const {
    if (!RelativeResourceCounted_ && !path.empty() && !path.StartsWith('/')) {
        if (auto* counters = GetRequestCounters()) {
            counters->CountRelativeResource();
            RelativeResourceCounted_ = true;
        }
    }
}

} // namespace NKikimr::NGRpcService
