#pragma once

// KLL-based partitioning keys for split-by-load; used only by autopartitioning_manager in this module.

#include "last_counter.h"

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <ydb/library/actors/core/log.h>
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
    TKey GetSplitKey();
    TKey GetSplitKey(TInstant now);
    bool MoreThanOneKey(TInstant since);
    void Merge(const TBasicPartitioningKeysManager& other);
    void RemoveOldSketches(TInstant now);

private:
    void EnsureSketch(TInstant now);

    static constexpr auto DEFAULT_SKETCH_LEVEL_SIZE = 100;
    static constexpr auto DEFAULT_MIN_WEIGHT = 16; // 16 bytes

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

template <class TKey>
TBasicPartitioningKeysManager<TKey>::TBasicPartitioningKeysManager(size_t numSketches, TDuration windowSize, size_t initialWeight)
    : WindowSize(windowSize),
      Rng(std::random_device{}()),
      InitialWeight(initialWeight)
{
    AFL_ENSURE(numSketches > 0)("reason", "numSketches must be greater than 0");
    SketchWindowSize = Max(Min(TDuration::Seconds(1), windowSize), windowSize / numSketches);
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::Add(TKey key, ui64 weight) {
    const TInstant now = Now();
    KeysCounter.Use(key, now);
    RemoveOldSketches(now);
    EnsureSketch(now);
    Sketches.back().Sketch.Add(key, weight);
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::Add(TKey key, ui64 weight, TInstant now) {
    KeysCounter.Use(key, now);
    RemoveOldSketches(now);
    EnsureSketch(now);
    Sketches.back().Sketch.Add(key, weight);
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::Merge(const TBasicPartitioningKeysManager& other) {
    KeysCounter.Merge(other.KeysCounter);
    auto currentSketch = Sketches.begin();
    for (const auto& sketch : other.Sketches) {
        while (currentSketch != Sketches.end() && currentSketch->StartTime + SketchWindowSize <= sketch.StartTime) {
            ++currentSketch;
        }

        if (currentSketch == Sketches.end()) {
            EnsureSketch(sketch.StartTime);
            currentSketch = std::prev(Sketches.end());
        }

        currentSketch->Sketch.Merge(sketch.Sketch);
    }
}

template <class TKey>
TKey TBasicPartitioningKeysManager<TKey>::GetMedianKey() {
    return GetMedianKey(Now());
}

template <class TKey>
TKey TBasicPartitioningKeysManager<TKey>::GetMedianKey(TInstant now) {
    RemoveOldSketches(now);

    TVector<std::pair<TKey, ui64>> keysWithWeights;
    for (const auto& sketch : Sketches) {
        const auto& levels = sketch.Sketch.GetLevels();
        for (const auto& level : levels) {
            for (const auto& item : level.Items) {
                keysWithWeights.emplace_back(item, level.Weight);
            }
        }
    }

    if (keysWithWeights.empty()) {
        return {};
    }

    return NKll::GetQuantile(keysWithWeights, 0.5);
}

template <class TKey>
TKey TBasicPartitioningKeysManager<TKey>::GetSplitKey() {
    return GetSplitKey(Now());
}

template <class TKey>
TKey TBasicPartitioningKeysManager<TKey>::GetSplitKey(TInstant now) {
    const TKey median = GetMedianKey(now);

    ui64 totalWeight = 0;
    ui64 weightBeforeMedian = 0;
    ui64 medianWeight = 0;
    std::optional<TKey> keyAfterMedian;
    for (const auto& sketch : Sketches) {
        for (const auto& level : sketch.Sketch.GetLevels()) {
            for (const auto& key : level.Items) {
                totalWeight += level.Weight;
                if (key < median) {
                    weightBeforeMedian += level.Weight;
                } else if (median < key) {
                    if (!keyAfterMedian || key < *keyAfterMedian) {
                        keyAfterMedian = key;
                    }
                } else {
                    medianWeight += level.Weight;
                }
            }
        }
    }

    const ui64 weightUpToMedian = weightBeforeMedian + medianWeight;
    const ui64 largerPartBeforeMedian = Max(weightBeforeMedian, totalWeight - weightBeforeMedian);
    const ui64 largerPartAfterMedian = Max(weightUpToMedian, totalWeight - weightUpToMedian);
    if (keyAfterMedian && largerPartAfterMedian < largerPartBeforeMedian) {
        return *keyAfterMedian;
    }
    return median;
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::RemoveOldSketches(TInstant now) {
    while (!Sketches.empty() && Sketches.front().StartTime + WindowSize < now) {
        Sketches.pop_front();
    }
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::EnsureSketch(TInstant now) {
    if (Sketches.empty() || Sketches.back().StartTime + SketchWindowSize <= now) {
        Sketches.push_back(
            KllSketchWrapper{
                NKll::TDynamicKllSketch<TKey>(DEFAULT_SKETCH_LEVEL_SIZE, Rng(), InitialWeight),
                now
            }
        );
    }
}

template <class TKey>
bool TBasicPartitioningKeysManager<TKey>::MoreThanOneKey(TInstant since) {
    return KeysCounter.Count(since) > 1;
}

} // namespace NKikimr::NPQ
