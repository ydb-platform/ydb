#pragma once

#include <util/system/types.h>

namespace NKikimr {

struct TVDiskResourceValues {
    ui64 DiskResourceAvailable;
    ui64 DiskResourceConsumed;
    ui64 BurstDurationRatio; // per mille
};

} // namespace NKikimr
