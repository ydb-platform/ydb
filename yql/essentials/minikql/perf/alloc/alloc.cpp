#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/public/udf/udf_allocator.h>

#include <benchmark/benchmark.h>

#include <array>
#include <cstdlib>

namespace {

constexpr size_t BatchSize = 10;
constexpr size_t AllocationSize = 32;

void FreeMalloc(const void* pointer, size_t) {
    free(const_cast<void*>(pointer));
}

template <void* (*Allocate)(ui64), void (*Free)(const void*, ui64)>
void RunAllocations(benchmark::State& state) {
    for (auto _ : state) {
        std::array<void*, BatchSize> pointers;
        for (void*& pointer : pointers) {
            pointer = Allocate(AllocationSize);
            *static_cast<volatile char*>(pointer) = 0xff;
        }
        for (void* pointer : pointers) {
            Free(pointer, AllocationSize);
        }
    }
}

void BenchmarkMalloc(benchmark::State& state) {
    RunAllocations<&malloc, &FreeMalloc>(state);
}
BENCHMARK(BenchmarkMalloc)->Name("malloc");

void BenchmarkMkql(benchmark::State& state) {
    NKikimr::NMiniKQL::TScopedAlloc scopedAlloc(__LOCATION__);
    RunAllocations<&UdfAllocateWithSize, &UdfFreeWithSize>(state);
}
BENCHMARK(BenchmarkMkql)->Name("mkql");

} // namespace
