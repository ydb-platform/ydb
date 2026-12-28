G_BENCHMARK()

SRCS(
    benchmark.cpp
)

PEERDIR(
    yql/essentials/utils/json
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
