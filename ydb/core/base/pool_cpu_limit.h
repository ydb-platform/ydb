#pragma once

#include <ydb/core/protos/node_whiteboard.pb.h>

#include <cmath>

namespace NKikimr {

inline constexpr ui64 MicroCoresPerCore = 1'000'000;

inline void SetPoolCpuLimit(NKikimrWhiteboard::TSystemStateInfo::TPoolStats& stats, double threads) {
    stats.SetLimit(static_cast<ui32>(threads));
    stats.SetLimitMicroCores(std::llround(threads * MicroCoresPerCore));
}

inline ui64 GetPoolCpuLimitMicroCores(const NKikimrWhiteboard::TSystemStateInfo::TPoolStats& stats) {
    return stats.HasLimitMicroCores() ? stats.GetLimitMicroCores() : stats.GetLimit() * MicroCoresPerCore;
}

} // namespace NKikimr
