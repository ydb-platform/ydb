#pragma once

#include <util/system/types.h>

namespace NKikimr::NHive {

inline constexpr ui64 MAX_REASSIGNS_WITHOUT_CONFIRMATION = 1000;
inline constexpr ui64 REASSIGN_CONFIRMATION_ERROR_MARGIN = 10;

// Zero represents a missing confirmation. Only operations above the threshold need one.
inline bool IsMonitoringTabletsCountConfirmed(ui64 count, i64 confirmedCount) {
    if (count <= MAX_REASSIGNS_WITHOUT_CONFIRMATION) {
        return true;
    }
    if (confirmedCount <= 0) {
        return false;
    }

    const ui64 confirmed = static_cast<ui64>(confirmedCount);
    const ui64 difference = count > confirmed ? count - confirmed : confirmed - count;
    return difference <= REASSIGN_CONFIRMATION_ERROR_MARGIN;
}

}
