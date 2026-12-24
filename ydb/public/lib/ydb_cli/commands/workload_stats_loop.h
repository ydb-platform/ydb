#pragma once

#include <ydb/public/lib/ydb_cli/common/common.h>

#include <util/datetime/base.h>
#include <util/generic/function_ref.h>
#include <util/generic/utility.h>

#include <atomic>

namespace NYdb::NConsoleClient {

inline void ValidateWorkloadWindow(ui32 seconds) {
    if (seconds == 0) {
        throw TMisuseException() << "--window must be at least one second.";
    }
}

// waitUntil returns true if the workload finished before the deadline.
// Returns the index of the first window that has not been reported.
inline ui32 RunWorkloadStatsLoop(TInstant startTime, TInstant stopTime, TDuration windowDuration,
                                 TFunctionRef<void(ui32)> printWindow, TFunctionRef<bool(TInstant)> waitUntil,
                                 const std::atomic_bool* errorFlag = nullptr, TFunctionRef<TInstant()> now = &Now) {
    ui32 window = 1;
    auto nextWindow = startTime + windowDuration;
    while (!errorFlag || !errorFlag->load()) {
        const auto current = now();
        if (current >= stopTime) {
            break;
        }
        if (current >= nextWindow) {
            printWindow(window++);
            nextWindow += windowDuration;
            continue;
        }

        auto deadline = Min(nextWindow, stopTime);
        if (errorFlag) {
            // Workers only set an atomic flag, so check it even during long windows.
            deadline = Min(deadline, current + TDuration::MilliSeconds(100));
        }
        if (waitUntil(deadline)) {
            break;
        }
    }
    return window;
}

inline bool WaitForStatsDeadline(TInstant deadline) {
    SleepUntil(deadline);
    return false;
}

} // namespace NYdb::NConsoleClient
