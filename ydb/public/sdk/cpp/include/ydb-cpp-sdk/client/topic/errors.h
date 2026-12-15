#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <library/cpp/retry/retry_policy.h>

namespace NYdb::inline Dev::NTopic {

//! Classifies a topic operation status for the default topic retry policy.
ERetryErrorClass GetRetryErrorClass(EStatus status);
//! Classifies a topic operation status using the updated topic retry rules.
ERetryErrorClass GetRetryErrorClassV2(EStatus status);

}  // namespace NYdb::NTopic
