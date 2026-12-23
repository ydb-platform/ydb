#include "mkql_rh_hash_test_utils.h"

#include <util/generic/algorithm.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NMiniKQL::NTest {
namespace {

constexpr unsigned Power2KeyShift = 32;
constexpr ui64 RehashKeyGroupSize = 16;
constexpr ui64 RehashKeyGroupStride = 64;
constexpr ui64 RehashKeyHalfGroupSize = RehashKeyGroupSize / 2;
constexpr ui64 RehashKeyHalfGroupStride = RehashKeyGroupStride / 2;

} // namespace

i32 FindMaxProbeDistance(const TCollisionSet& hashSet) {
    i32 maxDistance = 0;
    for (auto iterator = hashSet.Begin(); iterator != hashSet.End(); hashSet.Advance(iterator)) {
        if (hashSet.IsValid(iterator)) {
            const auto probe = ReadUnaligned<TCollisionSet::TPSLStorage>(hashSet.GetPslPtr(iterator));
            maxDistance = Max(maxDistance, probe.Distance);
        }
    }
    return maxDistance;
}

TVector<ui64> MakePower2Keys() {
    TVector<ui64> values(Reserve(Power2CollisionsKeyCount));
    for (ui64 index = 0; index < Power2CollisionsKeyCount; ++index) {
        values.push_back(index << Power2KeyShift);
    }
    return values;
}

TVector<ui64> MakeRehashKeys() {
    TVector<ui64> values(Reserve(RehashCollisionsKeyCount));
    for (ui64 index = 1; index <= RehashCollisionsKeyCount; ++index) {
        values.push_back(RehashKeyGroupStride * (index / RehashKeyGroupSize) +
                         ((index & RehashKeyHalfGroupSize) ? RehashKeyHalfGroupStride : 0) +
                         (index % RehashKeyHalfGroupSize));
    }
    return values;
}

} // namespace NKikimr::NMiniKQL::NTest
