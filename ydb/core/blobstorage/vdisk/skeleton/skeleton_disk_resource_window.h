#pragma once

#include <ydb/core/blobstorage/vdisk/common/vdisk_resource_values.h>

#include <library/cpp/time_provider/monotonic.h>

#include <deque>
#include <optional>

namespace NKikimr {

class TVDiskResourceWindow {
public:
    struct TSample {
        TMonotonic Time;
        TDuration Elapsed;
        std::optional<ui64> AvailableRate;
        // Deltas since the previous sample.
        ui64 CostNs;
        ui64 GreenNs;
        ui64 RedNs;
    };

    explicit TVDiskResourceWindow(TDuration maxSampleInterval);

    // Samples arrive in time order. A zero elapsed duration establishes the initial baseline.
    bool Observe(const TSample& sample);
    std::optional<TVDiskResourceValues> Summarize() const;

private:
    static constexpr TDuration WindowDuration = TDuration::Minutes(5);

    struct TInterval {
        TMonotonic End;
        ui64 AvailableRate;
        ui64 CostRate;
        ui64 GreenNs;
        ui64 RedNs;
    };

    const TDuration MaxSampleInterval;
    std::optional<ui64> PreviousAvailableRate;
    std::deque<TInterval> Intervals;
};

} // namespace NKikimr
