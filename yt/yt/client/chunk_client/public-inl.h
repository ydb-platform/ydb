#ifndef PUBLIC_INL_H_
#error "Direct inclusion of this file is not allowed, include public.h"
// For the sake of sane code completion.
#include "public.h"
#endif

#include <array>
#include <bit>
#include <limits>
#include <span>

namespace NYT::NChunkClient {

////////////////////////////////////////////////////////////////////////////////

//! Medium index layout. Numbers denote indexes, |X| marks sentinel slots.
/*
 *   Non-sentinel media slots (MaxMediumCount allowed entries)    Sentinel-only slots
 *                        V V V                                         V V V
 *                              GenericMediumIndex=126                                   MediumIndexBound
 *   0                          V                                                        V
 *   |--------------------------XX---------------------------|---------------------------|
 *                               ^                           ^
 *                               AllMediaIndex=127           RealMediumIndexBound
 *                              ^^
 *                              Legacy sentinels embedded into the real range for compatibility
 *
 * "Real" media correspond to actual master medium objects. Sentinels are special indexes
 * that do not have associated medium objects and are used for special purposes across APIs.
 * Because GenericMediumIndex/AllMediaIndex sit inside the real range, |RealMediumIndexBound|
 * exceeds the plain count limit by 2, to keep room for |MaxMediumCount| real media.
 * One must also avoid using comparison for checking the real-ness of a medium and must
 * use |IsValidRealMediumIndex| instead.
 */
//! Maximum allowed number of real (non-sentinel) media objects on a cluster.
//! NB: The bound on medium *indexes* for associated master media objects is *not* equal to this value.
//! See the diagram above for clarification.
constexpr int MaxMediumCount = 64'000;
//! Upper bound on medium indexes associated with real (non-sentinel) media.
//! NB: This value is intentionally |MaxMediumCount + 2| to account for the two in-range sentinels.
constexpr int RealMediumIndexBound = MaxMediumCount + 2;
//! All valid medium indexes (including sentinels) are in range |[0, MediumIndexBound)|.
//! The tail |[RealMediumIndexBound, MediumIndexBound)| is reserved for future sentinels.
constexpr int MediumIndexBound = MaxMediumCount + 100;

static_assert(TypicalMediumCount <= MaxMediumCount, "Typical medium count exceeds max medium count");
static_assert(MaxMediumCount <= RealMediumIndexBound, "Max medium count exceeds bound on real medium indexes");
static_assert(RealMediumIndexBound <= MediumIndexBound, "Real medium index bound exceeds medium index bound");

inline constexpr auto SentinelMediumIndexesStorage = [] {
    std::array<int, 2 + (MediumIndexBound - RealMediumIndexBound)> sentinels{
        GenericMediumIndex,
        AllMediaIndex,
    };
    for (int index = RealMediumIndexBound; index < MediumIndexBound; ++index) {
        sentinels[2 + (index - RealMediumIndexBound)] = index;
    }
    return sentinels;
}();

////////////////////////////////////////////////////////////////////////////////

constexpr int GetMaxMediumCount()
{
    return MaxMediumCount;
}

constexpr std::span<const int> GetSentinelMediumIndexes()
{
    return std::span<const int>(SentinelMediumIndexesStorage);
}

constexpr bool IsValidMediumIndex(int mediumIndex)
{
    return mediumIndex >= 0 && mediumIndex < MediumIndexBound;
}

template <class T>
constexpr bool MediumIndexFitsInto()
{
    return RealMediumIndexBound <= std::numeric_limits<T>::max();
}

constexpr bool MediumIndexFitsIntoBits(int bitCount)
{
    return bitCount >= static_cast<int>(
        std::bit_width(static_cast<unsigned int>(MediumIndexBound - 1)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkClient
