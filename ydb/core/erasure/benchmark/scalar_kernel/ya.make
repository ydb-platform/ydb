G_BENCHMARK(erasure-bench-scalar-kernel)

SIZE(LARGE)
TAG(ya:fat)
TIMEOUT(1800)

BENCHMARK_OPTS(--benchmark_min_time=0.1s)

CFLAGS(-DERASURE_BENCHMARK_IMPLEMENTATION=4)

SRCDIR(ydb/core/erasure/benchmark)

SRCS(
    erasure_bench.cpp
)

PEERDIR(
    ydb/core/erasure
)

END()
