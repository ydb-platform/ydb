G_BENCHMARK()

SIZE(MEDIUM)

ALLOCATOR(J)

PEERDIR(
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/public/udf
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    packer.cpp
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
