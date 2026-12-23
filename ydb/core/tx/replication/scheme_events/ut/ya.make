UNITTEST()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/testlib/default
    ydb/core/tx/replication/scheme_events
    library/cpp/testing/unittest
)

SRCS(
    dispatcher_ut.cpp
    replication_source_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
