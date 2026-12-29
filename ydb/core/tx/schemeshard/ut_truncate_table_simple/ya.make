UNITTEST_FOR(ydb/core/tx/schemeshard)

IF (SANITIZER_TYPE == "address")
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/core/kqp/ut/common
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
)

SRCS(
    ut_truncate_table_simple.cpp
)

YQL_LAST_ABI_VERSION()

END()
