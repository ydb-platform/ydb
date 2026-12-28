SRCS(
    yql/essentials/tests/sql_benchmarks/launcher.cpp
)

CFLAGS(-DYQL_SQL_BENCHMARK_SUITE=${REALPRJNAME})

PEERDIR(
    library/cpp/testing/common
)

DEPENDS(
    yql/essentials/tests/sql_benchmarks/runner
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/tests/sql_benchmarks/settings.inc)
