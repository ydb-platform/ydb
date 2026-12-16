G_BENCHMARK()

DEPENDS(
    yql/essentials/udfs/common/digest/impl
)

DATA(
    arcadia/yql/essentials/tests/sql_benchmarks/allocator/suites
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/tests/sql_benchmarks/common.inc)

END()
