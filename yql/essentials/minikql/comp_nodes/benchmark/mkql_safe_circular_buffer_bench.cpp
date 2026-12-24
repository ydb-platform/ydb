#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/mkql_safe_circular_buffer.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/string/cast.h>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

constexpr size_t ElementsPerCycle = 100;
constexpr size_t InputCycles = 100;
constexpr size_t OperationsPerCycle = 2 * ElementsPerCycle;
constexpr size_t InputValueCount = InputCycles * ElementsPerCycle;

TVector<NUdf::TUnboxedValue> MakeBufferValues() {
    TVector<NUdf::TUnboxedValue> values(Reserve(InputValueCount));
    for (size_t index = 0; index < InputValueCount; ++index) {
        values.push_back(NUdf::TUnboxedValue::Embedded(ToString(index)));
    }
    return values;
}

void UnboundedBufferFillDrain(benchmark::State& state) {
    const auto values = MakeBufferValues();
    TSafeCircularBuffer<NUdf::TUnboxedValue> buffer({}, NUdf::TUnboxedValuePod());
    size_t offset = 0;
    while (state.KeepRunningBatch(OperationsPerCycle)) {
        for (size_t index = 0; index < ElementsPerCycle; ++index) {
            buffer.PushBack(NUdf::TUnboxedValue(values[offset + index]));
        }
        benchmark::DoNotOptimize(buffer);
        for (size_t index = 0; index < ElementsPerCycle; ++index) {
            buffer.PopFront();
        }
        benchmark::DoNotOptimize(buffer);
        offset = (offset + ElementsPerCycle) % InputValueCount;
    }
    Y_ENSURE(buffer.Size() == 0, "Buffer was not emptied: " << buffer.Size());

    // PopFront never shrinks the buffer, so the final capacity is the peak.
    const auto peakCapacity = buffer.Capacity();
    state.counters["peak_buffer_slots"] = benchmark::Counter(peakCapacity);
    state.counters["peak_buffer_slots_bytes"] = benchmark::Counter(peakCapacity * sizeof(NUdf::TUnboxedValue));
}

BENCHMARK(UnboundedBufferFillDrain);

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
