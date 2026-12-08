UNITTEST_FOR(ydb/library/yql/providers/dq/mkql)

IF (SANITIZER_TYPE == "thread" OR WITH_VALGRIND)
    SIZE(LARGE)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    parser_ut.cpp
)

PEERDIR(
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/providers/common/mkql
    yql/essentials/public/udf
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql
    yql/essentials/sql/pg_dummy
    ydb/library/yql/udfs/common/clickhouse/client
    yql/essentials/udfs/common/yson2
    yql/essentials/utils/backtrace
    ydb/library/actors/core
    yql/essentials/udfs/common/compress_base
)

YQL_LAST_ABI_VERSION()

IF (MKQL_RUNTIME_VERSION)
    CFLAGS(
        -DMKQL_RUNTIME_VERSION=$MKQL_RUNTIME_VERSION
    )
ENDIF()

END()
