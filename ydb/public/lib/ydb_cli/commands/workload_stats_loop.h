#pragma once

#include <ydb/public/lib/ydb_cli/common/common.h>

#include <util/datetime/base.h>
#include <util/generic/function_ref.h>
#include <util/generic/utility.h>
#include <util/generic/ymath.h>

#include <atomic>
#include <cmath>

namespace NYdb::NConsoleClient {

inline void ValidateWorkloadWindow(ui32 seconds) {
    if (seconds == 0) {
        throw TMisuseException() << "--window must be at least one second.";
    }
}

struct TWorkloadStatsWindow {
    ui32 Index;
    double Seconds;
};

inline i64 WorkloadRate(double count, double seconds) {
    // Rounding avoids reporting 0 for one event collected just after the one-second mark.
    return seconds > 0 ? std::llround(count / seconds) : 0;
}

// waitUntil returns true if the workload finished before the deadline.
// The caller can report the final window after draining outstanding requests.
inline TWorkloadStatsWindow RunWorkloadStatsLoop(
    TInstant startTime, TInstant stopTime, TDuration windowDuration,
    TFunctionRef<void(TWorkloadStatsWindow)> printWindow, TFunctionRef<bool(TInstant)> waitUntil,
    const std::atomic_bool* errorFlag = nullptr, TFunctionRef<TInstant()> now = &Now) {
    auto previous = startTime;
    auto nextWindow = startTime + windowDuration;
    while (!errorFlag || !errorFlag->load()) {
        const auto current = now();
        if (current >= stopTime) {
            break;
        }
        if (current >= nextWindow) {
            // A single drain consumes all events since the last sample, even if
            // slow output crossed several deadlines. Keep the original cadence.
            const ui32 index = (current - startTime).MicroSeconds() / windowDuration.MicroSeconds();
            printWindow({index, (current - previous).SecondsFloat()});
            previous = current;
            nextWindow = startTime + (index + 1ull) * windowDuration;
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
    const ui32 lastIndex = CeilDiv((stopTime - startTime).MicroSeconds(), windowDuration.MicroSeconds());
    return {lastIndex, (stopTime - previous).SecondsFloat()};
}

inline bool WaitForStatsDeadline(TInstant deadline) {
    SleepUntil(deadline);
    return false;
}

} // namespace NYdb::NConsoleClient
