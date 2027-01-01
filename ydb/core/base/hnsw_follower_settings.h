#pragma once

#include <util/datetime/base.h>

namespace NKikimr {

inline constexpr TDuration HnswFollowerReadEdgeInterval = TDuration::Seconds(1);
inline constexpr TDuration HnswFollowerSnapshotLag = TDuration::Seconds(2);

}
