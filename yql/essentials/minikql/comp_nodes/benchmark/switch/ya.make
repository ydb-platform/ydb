G_BENCHMARK()

PEERDIR(
    yql/essentials/minikql/comp_nodes/test_support/llvm16
    yql/essentials/minikql/codegen/llvm16
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(bench.cpp)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
