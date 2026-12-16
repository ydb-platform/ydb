YQL_CURRENT_ABI_VERSION()

SRCS(
    benchmark.cpp
)

PEERDIR(
    yql/essentials/tools/purebench/gbenchmark
)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    TIMEOUT(3000)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
    TIMEOUT(600)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)
