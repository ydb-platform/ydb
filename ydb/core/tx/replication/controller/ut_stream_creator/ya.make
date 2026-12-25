UNITTEST_FOR(ydb/core/tx/replication/controller)

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

TIMEOUT(600)

PEERDIR(
    ydb/core/tx/replication/ut_helpers
    library/cpp/testing/unittest
)

SRCS(
    stream_creator_ut.cpp
    stream_remover_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
