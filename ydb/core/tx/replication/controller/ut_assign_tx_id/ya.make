UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()

SIZE(MEDIUM)

TIMEOUT(600)

PEERDIR(
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/draft
    ydb/core/tx/replication/ut_helpers
    library/cpp/testing/unittest
)

SRCS(
    allocated_tx_ids_ut.cpp
    assign_tx_id_ut.cpp
    global_write_txs_ut.cpp
    transactions_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
