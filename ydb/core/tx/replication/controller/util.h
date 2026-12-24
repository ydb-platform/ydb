#pragma once

#include <ydb/core/util/backoff.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NReplication::NController {

inline TString& TruncatedIssue(TString& issue) {
    static constexpr ui32 sizeLimit = 2_KB;
    static constexpr TStringBuf ellipsis = "...";

    if (issue.size() > sizeLimit) {
        auto len = sizeLimit - ellipsis.size();
        while (len && (static_cast<ui8>(issue[len]) & 0xC0) == 0x80) { // keep UTF-8 characters whole
            --len;
        }
        issue.resize(len);
        issue.append(ellipsis);
    }

    return issue;
}

inline auto DefaultRetryableErrors() {
    using EStatus = NYdb::EStatus;
    return TVector<EStatus>{
        EStatus::ABORTED,
        EStatus::UNAVAILABLE,
        EStatus::OVERLOADED,
        EStatus::TIMEOUT,
        EStatus::BAD_SESSION,
        EStatus::SESSION_EXPIRED,
        EStatus::CANCELLED,
        EStatus::UNDETERMINED,
        EStatus::SESSION_BUSY,
        EStatus::CLIENT_DISCOVERY_FAILED,
        EStatus::CLIENT_LIMITS_REACHED,
    };
}

inline bool IsRetryableError(const NYdb::TStatus status, const TVector<NYdb::EStatus>& retryable) {
    switch (status.GetStatus()) {
    case NYdb::EStatus::CLIENT_UNAUTHENTICATED:
    case NYdb::EStatus::CLIENT_CALL_UNIMPLEMENTED:
        return false;
    case NYdb::EStatus::TRANSPORT_UNAVAILABLE:
        for (const auto& issue : status.GetIssues()) {
            // A malformed name is an invalid setting. A missing DNS name can
            // recover (including a discovered endpoint), like other outages.
            if (issue.GetMessage().contains("Misformatted domain name")
                || issue.GetMessage().contains("Client TLS credentials validation failed"))
            {
                return false;
            }
        }
        return true;
    default:
        return status.IsTransportError() || Find(retryable, status.GetStatus()) != retryable.end();
    }
}

inline bool IsRetryableError(const NYdb::TStatus status) {
    static auto defaultRetryableErrors = DefaultRetryableErrors();
    return IsRetryableError(status, defaultRetryableErrors);
}

inline bool IsRetryableError(const NYdb::TStatus& status, const TBackoff& backoff) {
    if (!IsRetryableError(status)) {
        return false;
    }

    // Endpoint availability has no finite recovery deadline. Preserve the
    // discovery budget for server errors, and the terminal setting/auth checks.
    switch (status.GetStatus()) {
    case NYdb::EStatus::TRANSPORT_UNAVAILABLE:
    case NYdb::EStatus::CLIENT_DISCOVERY_FAILED:
    case NYdb::EStatus::CLIENT_DEADLINE_EXCEEDED:
        return true;
    default:
        return backoff.HasMore();
    }
}

}
