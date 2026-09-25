G_BENCHMARK(erasure-bench)

SIZE(LARGE)

TAG(ya:fat)

TIMEOUT(1800)

BENCHMARK_OPTS(--benchmark_min_time=0.1s)

SRCS(
    erasure_bench.cpp
)

PEERDIR(
    ydb/core/erasure
)

END()
