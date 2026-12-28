#pragma once

#include "partitioning_keys_manager.h"

#include <util/generic/vector.h>
#include <ydb/library/actors/core/log.h>

#include <map>

namespace NKikimr::NPQ {

template <class TKey>
TBasicPartitioningKeysManager<TKey>::TBasicPartitioningKeysManager(size_t numSketches, TDuration windowSize, size_t initialWeight)
    : WindowSize(windowSize),
      Rng(std::random_device{}()),
      InitialWeight(initialWeight)
{
    YDB_LOG_ENSURE(numSketches > 0,
        {"reason", "numSketches must be greater than 0"});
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
std::optional<TKey> TBasicPartitioningKeysManager<TKey>::FindBalancedSplitKey(TInstant now) {
    RemoveOldSketches(now);

    std::map<TKey, ui64> keyToWeight;
    ui64 totalWeight = 0;
    for (const auto& sketch : Sketches) {
        for (const auto& level : sketch.Sketch.GetLevels()) {
            for (const auto& key : level.Items) {
                keyToWeight[key] += level.Weight;
                totalWeight += level.Weight;
            }
        }
    }

    ui64 weightBefore = 0;
    for (const auto& [key, weight] : keyToWeight) {
        if (weightBefore >= totalWeight - weightBefore - weight) {
            if (Min(weightBefore, totalWeight - weightBefore) * 100 < totalWeight * MIN_SPLIT_SIDE_WEIGHT_PERCENT) {
                return std::nullopt;
            }
            return key;
        }
        weightBefore += weight;
    }
    return std::nullopt;
}

template <class TKey>
void TBasicPartitioningKeysManager<TKey>::CleanUp(TInstant now) {
    RemoveOldSketches(now);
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
