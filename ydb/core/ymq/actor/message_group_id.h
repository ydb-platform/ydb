#pragma once

#include <ydb/core/protos/sqs.pb.h>

#include <optional>

namespace NKikimr::NSQS {

    // Unset MessageGroupId is not a partition key. An explicit value, including an empty string, is.
    inline std::optional<TString> MessageGroupIdForTopicWrite(const TSendMessageRequest& request) {
        if (!request.HasMessageGroupId()) {
            return std::nullopt;
        }
        return request.GetMessageGroupId();
    }

} // namespace NKikimr::NSQS
