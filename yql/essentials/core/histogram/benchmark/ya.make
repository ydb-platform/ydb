G_BENCHMARK()

SRCS(
    eq_height_histogram_bench.cpp
)

PEERDIR(
    yql/essentials/core/histogram
    yql/essentials/core/histogram/test_support
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
