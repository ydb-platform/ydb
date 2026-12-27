#include "process_start_time.h"

#include <util/datetime/process_uptime.h>

namespace NMonitoring {
    ui32 GetProcessStartTimeSeconds() noexcept {
        static const ui32 startTimeSeconds = []() -> ui32 {
            try {
                return static_cast<ui32>((TInstant::Now() - ProcessUptime()).Seconds());
            } catch (...) {
                return 0;
            }
        }();
        return startTimeSeconds;
    }
}
