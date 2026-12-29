UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(79)
ELSE()
    SPLIT_FACTOR(50)
ENDIF()

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()
SIZE(MEDIUM)

SRCS(
    kqp_indexes_prefixed_vector_ut.cpp
)

PEERDIR(
    library/cpp/threading/local_executor
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/library/yql/providers/common/http_gateway
    ydb/library/yql/udfs/common/knn
    yql/essentials/sql/pg_dummy
    ydb/public/sdk/cpp/adapters/issue
)

YQL_LAST_ABI_VERSION()

END()
