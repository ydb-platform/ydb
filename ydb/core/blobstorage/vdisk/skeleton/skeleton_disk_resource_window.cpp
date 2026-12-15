#include "skeleton_disk_resource_window.h"

#include <algorithm>
#include <limits>
#include <utility>

namespace NKikimr {

TVDiskResourceWindow::TVDiskResourceWindow(TDuration maxSampleInterval)
    : MaxSampleInterval(maxSampleInterval)
{}

bool TVDiskResourceWindow::Observe(const TSample& sample) {
    while (!Intervals.empty() && Intervals.front().End + WindowDuration <= sample.Time) {
        Intervals.pop_front();
    }

    const std::optional<ui64> previousAvailableRate = std::exchange(PreviousAvailableRate, sample.AvailableRate);
    if (!previousAvailableRate || !sample.AvailableRate || !sample.Elapsed || sample.Elapsed > MaxSampleInterval) {
        return false;
    }

    const unsigned __int128 costRate = static_cast<unsigned __int128>(sample.CostNs) * 1'000'000 / sample.Elapsed.MicroSeconds();
    Intervals.push_back({
        .End = sample.Time,
        .AvailableRate = std::min(*previousAvailableRate, *sample.AvailableRate),
        .CostRate = static_cast<ui64>(std::min<unsigned __int128>(costRate, std::numeric_limits<ui64>::max())),
        .GreenNs = sample.GreenNs,
        .RedNs = sample.RedNs,
    });
    return true;
}

std::optional<TVDiskResourceValues> TVDiskResourceWindow::Summarize() const {
    if (Intervals.empty()) {
        return std::nullopt;
    }

    ui64 minAvailableRate = Intervals.front().AvailableRate;
    ui64 maxCostRate = 0;
    ui64 greenNs = 0;
    ui64 redNs = 0;
    for (const TInterval& interval : Intervals) {
        minAvailableRate = std::min(minAvailableRate, interval.AvailableRate);
        maxCostRate = std::max(maxCostRate, interval.CostRate);
        greenNs += interval.GreenNs;
        redNs += interval.RedNs;
    }
    const ui64 durationNs = greenNs + redNs;
    if (!durationNs) {
        return std::nullopt;
    }
    return TVDiskResourceValues{
        .DiskResourceAvailable = minAvailableRate,
        .DiskResourceConsumed = maxCostRate,
        // Scaling a few minutes of nanoseconds by 1,000 fits in ui64.
        .BurstDurationRatio = redNs * 1'000 / durationNs,
    };
}

} // namespace NKikimr
