#pragma once

#include <yql/essentials/minikql/comp_nodes/mkql_rh_hash.h>

#include <util/generic/vector.h>

namespace NKikimr::NMiniKQL::NTest {

using TCollisionSet = TRobinHoodHashSet<ui64>;

inline constexpr ui64 Power2CollisionsKeyCount = 10'000;
inline constexpr i32 Power2CollisionsProbeDistanceLimit = 10;

inline constexpr ui64 RehashCollisionsKeyCount = 1'500'000;
inline constexpr i32 RehashCollisionsProbeDistanceLimit = 20;

TVector<ui64> MakePower2Keys();
TVector<ui64> MakeRehashKeys();
i32 FindMaxProbeDistance(const TCollisionSet& hashSet);

} // namespace NKikimr::NMiniKQL::NTest
