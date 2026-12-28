#pragma once

#include <util/system/align.h>
#include <util/system/types.h>

#include <limits>

namespace NActors::NSchedulerPrivate {
    constexpr ui64 MaxTimestamp = std::numeric_limits<ui64>::max();

    inline ui64 SaturatingAdd(ui64 timestamp, ui64 delta) noexcept {
        return delta > MaxTimestamp - timestamp ? MaxTimestamp : timestamp + delta;
    }

    inline ui64 SaturatingAlignUp(ui64 timestamp, ui64 alignment) noexcept {
        return SaturatingAdd(timestamp, AlignUpSpace(timestamp, alignment));
    }
}
