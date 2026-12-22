G_BENCHMARK()

SRCS(
    yql_ast_bench.cpp
)

PEERDIR(
    yql/essentials/ast
    yql/essentials/ast/test_support
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
