UNITTEST()

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

SRCS(
    coro_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tx/replication/scheme_events/coro
    ydb/core/tx/replication/scheme_events/proto
    ydb/core/tx/scheme_cache
    ydb/library/actors/core
    ydb/library/actors/testlib
    ydb/library/services
)

END()
