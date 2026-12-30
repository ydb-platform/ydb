G_BENCHMARK(erasure-bench)

SIZE(SMALL)

# Smoke run for CI: one iteration per case, results are still validated.
# For real measurements run the binary directly with --benchmark_min_time etc.
BENCHMARK_OPTS(--benchmark_min_time=1x)

SRCS(
    erasure_bench.cpp
)

PEERDIR(
    ydb/core/erasure
)

END()
