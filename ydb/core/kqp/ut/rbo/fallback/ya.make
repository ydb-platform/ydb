UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(5)

SIZE(MEDIUM)
REQUIREMENTS(cpu:2)

SRCS(
    kqp_rbo_effects_guards_fallback_ut.cpp
    kqp_rbo_generated_sources_fallback_ut.cpp
    kqp_rbo_index_returning_fallback_ut.cpp
    kqp_rbo_index_writes_fallback_ut.cpp
    kqp_rbo_shared_effects_fallback_ut.cpp
    kqp_rbo_yql_fallback_ut.cpp
)

PEERDIR(
    ydb/core/kqp/common/simple
    ydb/core/kqp/ut/common
    ydb/core/kqp/ut/olap/helpers
    ydb/core/statistics/ut_common
    ydb/library/plan2svg
    ydb/library/yql/udfs/common/knn
    ydb/library/yql/udfs/statistics_internal
    ydb/public/lib/ut_helpers
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/hyperloglog
    yql/essentials/udfs/common/url_base
)

ADDINCL(
    yql/essentials/parser/pg_wrapper/postgresql/src/include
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
