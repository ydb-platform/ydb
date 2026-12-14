#include "base.h"

#include <ydb/public/api/protos/annotations/sensitive.pb.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <util/charset/utf8.h>
#include <util/string/cast.h>

namespace NKikimr::NGRpcService {
namespace {

TString QueryErrorReason(const NYql::TIssues& issues) {
    NYql::TIssueCode code = NYql::DEFAULT_ERROR;
    ui16 depth = 0;
    for (const auto& issue : issues) {
        NYql::WalkThroughIssues(issue, /*leafOnly=*/false, [&](const NYql::TIssue& current, ui16 level) {
            if (current.GetSeverity() <= NYql::TSeverityIds::S_ERROR && current.GetCode() != NYql::DEFAULT_ERROR
                && (code == NYql::DEFAULT_ERROR || level > depth)) {
                code = current.GetCode();
                depth = level;
            }
        });
    }
    if (code == NYql::DEFAULT_ERROR) {
        return {};
    }
    const auto& name = NYql::TIssuesIds::EIssueCode_Name(code);
    return name.empty() ? "Issue " + ToString(code) : TString(name);
}

} // namespace

void AddAuditLogReason(TAuditLogParts& parts, Ydb::StatusIds::StatusCode status,
    const NYql::TIssues& issues, const NProtoBuf::Descriptor& requestType)
{
    if (status == Ydb::StatusIds::SUCCESS) {
        return;
    }
    auto& reason = parts["reason"];
    if (!reason.empty()) {
        return;
    }
    // Query diagnostics (e.g. Ensure) can contain parameter or row values, even for a prepared query.
    const auto* parameters = requestType.FindFieldByName("parameters");
    reason = parameters && parameters->options().GetExtension(Ydb::sensitive)
        ? QueryErrorReason(issues) : issues.ToOneLineString();
    if (reason.empty()) {
        reason = Ydb::StatusIds::StatusCode_IsValid(status)
            ? TString(Ydb::StatusIds::StatusCode_Name(status))
            : ToString(static_cast<int>(status));
    }

    // Keep diagnostics bounded, just like query text, without splitting UTF-8 characters.
    constexpr size_t MaxReasonSize = 1024;
    constexpr TStringBuf Truncated = "... [truncated]";
    if (reason.size() > MaxReasonSize) {
        size_t end = MaxReasonSize - Truncated.size();
        while (IsUTF8ContinuationByte(reason[end])) {
            --end;
        }
        reason.resize(end);
        reason += Truncated;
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
