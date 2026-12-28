UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

PEERDIR(
    ydb/core/persqueue/events
    ydb/core/tx/replication/ut_helpers
    ydb/public/sdk/cpp/src/client/draft
    library/cpp/testing/unittest
)

SRCS(
    dst_creator_ut.cpp
    topic_mirroring_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
