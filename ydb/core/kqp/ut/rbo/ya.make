UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(16)

SIZE(MEDIUM)
REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ENDIF()

SRCS(
    kqp_rbo_cbo_filters_ut.cpp
    kqp_rbo_copy_ut.cpp
    kqp_rbo_global_ut.cpp
)

PEERDIR(
    library/cpp/resource
    ydb/core/kqp/common/simple
    ydb/core/kqp/ut/common
    ydb/core/kqp/ut/olap/helpers
    ydb/core/statistics/ut_common
    ydb/library/benchmarks/queries/tpch
    ydb/library/plan2svg
    ydb/library/yql/udfs/statistics_internal
    ydb/public/lib/ut_helpers
    yql/essentials/parser/pg_wrapper
    yql/essentials/providers/common/udf_resolve
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/hyperloglog
    yql/essentials/udfs/common/url_base
)

ADDINCL(
    yql/essentials/parser/pg_wrapper/postgresql/src/include
)

DATA (
    arcadia/ydb/core/kqp/ut/join/data
    arcadia/ydb/core/kqp/ut/rbo/data
)

RESOURCE(
    ydb/library/benchmarks/gen_queries/consts.yql consts.yql
    ydb/library/benchmarks/gen_queries/consts_decimal.yql consts_decimal.yql
)


IF (OS_WINDOWS)
CFLAGS(
   "-D__thread=__declspec(thread)"
   -Dfstat=microsoft_native_fstat
   -Dstat=microsoft_native_stat
)
ENDIF()

NO_COMPILER_WARNINGS()

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    join_order
    statistics
    effects
    olap
    basic
    reads
    joins
    aggregation
    subqueries
    explain
    metadata
    physical
    fallback
    workloads
    snapshot
)
