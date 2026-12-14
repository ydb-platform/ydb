#include "base.h"

#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <util/string/cast.h>

namespace NKikimr::NGRpcService {
namespace {

// Prefer the innermost coded error over the context that wraps it.
struct TErrorCodeSelector {
    NYql::TIssueCode Code = NYql::DEFAULT_ERROR;
    size_t Depth = 0;

    void Consider(NYql::TIssueCode code, ui32 severity, size_t depth) {
        if (severity <= NYql::TSeverityIds::S_ERROR && code != NYql::DEFAULT_ERROR
            && (Code == NYql::DEFAULT_ERROR || depth > Depth)) {
            Code = code;
            Depth = depth;
        }
    }
};

NYql::TIssueCode GetAuditIssueCode(const NYql::TIssues& issues) {
    TErrorCodeSelector selector;
    for (const auto& issue : issues) {
        NYql::WalkThroughIssues(issue, /*leafOnly=*/false, [&](const NYql::TIssue& current, ui16 level) {
            selector.Consider(current.GetCode(), current.GetSeverity(), level);
        });
    }
    return selector.Code;
}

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
    // Visit the protobuf in place, keeping only one cursor per nesting level.
    struct TCursor {
        const TMessages* Issues;
        int Next = 0;
    };
    TErrorCodeSelector selector;
    TStackVec<TCursor, 8> stack;
    stack.push_back({&issues});
    while (!stack.empty()) {
        auto& cursor = stack.back();
        if (cursor.Next == cursor.Issues->size()) {
            stack.pop_back();
            continue;
        }
        const auto& issue = cursor.Issues->Get(cursor.Next++);
        selector.Consider(issue.issue_code(), issue.severity(), stack.size());
        if (!issue.issues().empty()) {
            stack.push_back({&issue.issues()});
        }
    }
    if (selector.Code != NYql::DEFAULT_ERROR) {
        Code = selector.Code;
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
    const auto code = Code != NYql::DEFAULT_ERROR ? Code : GetAuditIssueCode(manager.GetIssues());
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
