UNITTEST()

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

TIMEOUT(600)

PEERDIR(
    ydb/core/tx/replication/scheme_events
    ydb/core/tx/replication/ut_helpers
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
    library/cpp/testing/unittest
)

SRCS(
    event_delivery_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
