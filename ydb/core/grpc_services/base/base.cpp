#include "base.h"

#include <library/cpp/string_utils/relaxed_escaper/relaxed_escaper.h>

#include <util/charset/utf8.h>
#include <util/string/cast.h>

namespace NKikimr::NGRpcService {

void AddAuditLogReason(TAuditLogParts& parts, Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues) {
    if (status == Ydb::StatusIds::SUCCESS) {
        return;
    }
    auto& reason = parts["reason"];
    if (!reason.empty()) {
        return;
    }
    reason = NEscJ::EscapeJ<false, true>(issues.ToOneLineString());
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
