#pragma once

#include "consts.h"

#include <aws/core/utils/memory/stl/AWSString.h>
#include <util/datetime/base.h>
#include <util/generic/function_ref.h>
#include <util/system/types.h>

#include <atomic>
#include <chrono>
#include <mutex>

namespace NYdb::NConsoleClient {

    inline ui64 ExtractSendTimestamp(const Aws::String& messageBody) {
        auto sepIndex = messageBody.find(SQS_MESSAGE_START_TIME_SEPARATOR);
        if (sepIndex == std::string::npos) {
            return 0;
        }
        return std::stoull(messageBody.substr(0, sepIndex));
    }

    inline bool TryStartSqsRequestLocked(size_t& startedCount, size_t workersCount,
                                         const std::atomic_bool& errorFlag, TInstant endTime,
                                         TFunctionRef<void(TDuration)> waitForSlot, TFunctionRef<TInstant()> clock = &Now) {
        for (;;) {
            const auto now = clock();
            if (now >= endTime || errorFlag.load()) {
                return false;
            }
            // Allow one running request and one queued request per worker.
            if (startedCount < workersCount * 2) {
                ++startedCount;
                return true;
            }
            waitForSlot(endTime - now);
        }
    }

    template <class TParams>
    bool TryStartSqsRequest(const TParams& params, TInstant endTime) {
        std::unique_lock lock(*params.Mutex);
        return TryStartSqsRequestLocked(*params.StartedCount, params.WorkersCount, *params.ErrorFlag, endTime,
            [&](TDuration timeout) {
                params.FinishedCond->wait_for(lock, std::chrono::microseconds(timeout.MicroSeconds()));
            });
    }

} // namespace NYdb::NConsoleClient
