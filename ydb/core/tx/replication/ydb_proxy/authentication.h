#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

namespace NKikimrReplication {
    class TConnectionParams;
}

namespace NKikimr::NReplication {

enum class EAuthFailurePolicy {
    SourceRejectionOnly,
    StaticLoginInitialization,
};

enum class EAuthFailure {
    None,
    Retry,
    Stop,
};

EAuthFailurePolicy GetAuthFailurePolicy(const NKikimrReplication::TConnectionParams& params);

inline EAuthFailure ClassifyAuthFailure(NYdb::EStatus status, EAuthFailurePolicy policy) {
    switch (status) {
    case NYdb::EStatus::UNAUTHORIZED:
        return EAuthFailure::Stop;
    case NYdb::EStatus::CLIENT_UNAUTHENTICATED:
        // A remote static Login rejection is terminal. IAM initialization can recover on retry.
        return policy == EAuthFailurePolicy::StaticLoginInitialization ? EAuthFailure::Stop : EAuthFailure::Retry;
    default:
        return EAuthFailure::None;
    }
}

}
