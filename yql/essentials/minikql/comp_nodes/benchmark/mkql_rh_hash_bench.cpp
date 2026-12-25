#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_rh_hash_test_utils.h>

#include <util/generic/maybe.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

using NTest::TCollisionSet;

void InsertKey(TCollisionSet& table, ui64 key) {
    bool isNew;
    table.Insert(key, isNew);
    if (isNew) {
        table.CheckGrow();
    }
}

void InsertKeys(TCollisionSet& table, const TVector<ui64>& keys) {
    for (const auto key : keys) {
        InsertKey(table, key);
    }
}

void RehashSet(const TCollisionSet& source, TCollisionSet& destination) {
    for (auto iterator = source.Begin(); iterator != source.End(); source.Advance(iterator)) {
        if (source.IsValid(iterator)) {
            InsertKey(destination, source.GetKeyValue(iterator));
        }
    }
}

struct TTableMetrics {
    i32 MaxProbeDistance = 0;
    ui64 StorageBytes = 0;
};

TTableMetrics InspectTable(const TCollisionSet& table, ui64 expectedSize, i32 distanceLimit) {
    Y_ENSURE(table.GetSize() == expectedSize, "Expected " << expectedSize << " keys, got " << table.GetSize());
    const auto distance = NTest::FindMaxProbeDistance(table);
    Y_ENSURE(distance < distanceLimit, "Excessive probe distance: " << distance);
    return {.MaxProbeDistance = distance, .StorageBytes = table.GetCapacity() * table.GetCellSize()};
}

template <typename TFill>
TTableMetrics MeasureTableBuild(benchmark::State& state, ui64 keyCount, i32 distanceLimit, TFill fill) {
    // The table hashes its own address. Rebuild it in the same slot and key order as the untimed sample.
    TMaybe<TCollisionSet> table;
    fill(table.Emplace());
    const auto metrics = InspectTable(*table, keyCount, distanceLimit);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto& destination = table.Emplace();
        fill(destination);
        benchmark::DoNotOptimize(destination);
    }
    return metrics;
}

void Power2Collisions(benchmark::State& state) {
    const auto keys = NTest::MakePower2Keys();
    const auto metrics = MeasureTableBuild(state, keys.size(), NTest::Power2CollisionsProbeDistanceLimit, [&](TCollisionSet& destination) {
        InsertKeys(destination, keys);
    });
    state.counters["max_probe_distance"] = benchmark::Counter(metrics.MaxProbeDistance);
    state.counters["table_storage_bytes"] = benchmark::Counter(metrics.StorageBytes);
}

void RehashCollisions(benchmark::State& state) {
    TCollisionSet source;
    InsertKeys(source, NTest::MakeRehashKeys());
    const auto before = InspectTable(source, NTest::RehashCollisionsKeyCount, NTest::RehashCollisionsProbeDistanceLimit);
    const auto after = MeasureTableBuild(state, source.GetSize(), NTest::RehashCollisionsProbeDistanceLimit, [&](TCollisionSet& destination) {
        RehashSet(source, destination);
    });
    state.counters["max_probe_distance_before"] = benchmark::Counter(before.MaxProbeDistance);
    state.counters["max_probe_distance_after"] = benchmark::Counter(after.MaxProbeDistance);
    state.counters["table_storage_bytes"] = benchmark::Counter(before.StorageBytes + after.StorageBytes);
}

BENCHMARK(Power2Collisions);
BENCHMARK(RehashCollisions);

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
