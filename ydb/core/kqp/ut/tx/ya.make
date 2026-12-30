UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(80)
ELSE()
    SPLIT_FACTOR(50)
ENDIF()

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()
SIZE(MEDIUM)

SRCS(
    kqp_locks_tricky_ut.cpp
    kqp_locks_ut.cpp
    kqp_mvcc_ut.cpp
    kqp_read_committed_ut.cpp
    kqp_read_committed_pg_ut.cpp
    kqp_read_your_writes_ut.cpp
    kqp_sink_locks_ut.cpp
    kqp_sink_mvcc_ut.cpp
    kqp_sink_tx_ut.cpp
    kqp_snapshot_isolation_ut.cpp
    kqp_tx_ut.cpp
    kqp_unsafe_truncate_ut.cpp
    kqp_tx_commit_timestamp_cdc_ut.cpp
    kqp_rollback.cpp
    kqp_online_ro_ut.cpp
)

PEERDIR(
    ydb/core/kqp
    ydb/core/kqp/common/simple
    ydb/core/kqp/ut/common
    ydb/core/tx/columnshard/hooks/testing
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
