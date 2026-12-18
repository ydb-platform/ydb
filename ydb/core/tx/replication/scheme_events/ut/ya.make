UNITTEST()

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

SRCS(
    async_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet
    ydb/core/tx/replication/scheme_events/async
    ydb/core/tx/replication/scheme_events/proto
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/library/actors/async
    ydb/library/actors/core
    ydb/library/actors/testlib
    ydb/library/services
)

END()
