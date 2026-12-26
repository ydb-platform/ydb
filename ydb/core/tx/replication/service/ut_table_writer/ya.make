UNITTEST_FOR(ydb/core/tx/replication/service)

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

PEERDIR(
    ydb/core/tx/datashard/ut_common
    ydb/core/tx/replication/ut_helpers
    ydb/core/tx/replication/ydb_proxy
    library/cpp/string_utils/base64
    library/cpp/testing/unittest
)

SRCS(
    table_writer_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
