#pragma once

// KLL-based partitioning keys for split-by-load; used only by autopartitioning_manager in this module.

#include "last_counter.h"

#include <util/datetime/base.h>
#include <ydb/library/kll_median/dynamic_sketch.h>

#include <deque>
#include <optional>
#include <random>

namespace NKikimr::NPQ {

using TUint128 = unsigned __int128;

template <class TKey>
struct TBasicPartitioningKeysManager {
    TBasicPartitioningKeysManager(size_t numSketches, TDuration windowSize, size_t initialWeight = DEFAULT_MIN_WEIGHT);
    void Add(TKey key, ui64 weight);
    void Add(TKey key, ui64 weight, TInstant now);
    TKey GetMedianKey();
    TKey GetMedianKey(TInstant now);
    std::optional<TKey> FindBalancedSplitKey(TInstant now);
    bool MoreThanOneKey(TInstant since);
    void Merge(const TBasicPartitioningKeysManager& other);
    void CleanUp(TInstant now);

private:
    void RemoveOldSketches(TInstant now);
    void EnsureSketch(TInstant now);

    static constexpr auto DEFAULT_SKETCH_LEVEL_SIZE = 100;
    static constexpr auto DEFAULT_MIN_WEIGHT = 16; // 16 bytes
    static constexpr ui64 MIN_SPLIT_SIDE_WEIGHT_PERCENT = 10;

    struct KllSketchWrapper {
        NKll::TDynamicKllSketch<TKey> Sketch;
        TInstant StartTime;
    };

    std::deque<KllSketchWrapper> Sketches;
    const TDuration WindowSize;
    TDuration SketchWindowSize;
    TLastCounter<TKey> KeysCounter;

    std::mt19937_64 Rng;
    size_t InitialWeight;
};

using TPartitioningKeysManager = TBasicPartitioningKeysManager<TUint128>;

extern template struct TBasicPartitioningKeysManager<TUint128>;

} // namespace NKikimr::NPQ
