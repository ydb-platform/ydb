UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(10)

IF (SANITIZER_TYPE == "address")
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:2)
ELSEIF (SANITIZER_TYPE)
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:1)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    kqp_cwl.cpp
    kqp_cwl_qs.cpp
)

PEERDIR(
    contrib/libs/fmt
    library/cpp/threading/local_executor
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/core/tx/columnshard/hooks/testing
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
    ydb/public/lib/ut_helpers
    ydb/public/sdk/cpp/src/client/operation
    ydb/public/sdk/cpp/src/client/types/operation
)

YQL_LAST_ABI_VERSION()

END()
