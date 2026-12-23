UNITTEST_FOR(ydb/core/tx/replication/controller)

SIZE(SMALL)

TIMEOUT(60)

PEERDIR(
    ydb/core/protos
    ydb/core/testlib/pg
    library/cpp/testing/unittest
)

SRCS(
    replication_aggregate_ut.cpp
    replication_ut.cpp
    worker_lag_expiry_queue_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
