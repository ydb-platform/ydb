UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/tablet_flat/test/libs/table
    ydb/core/tx/replication/ut_helpers
    library/cpp/testing/unittest
)

SRCS(
    schema_sync_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
