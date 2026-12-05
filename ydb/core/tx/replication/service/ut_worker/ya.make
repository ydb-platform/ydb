UNITTEST_FOR(ydb/core/tx/replication/service)

FORK_SUBTESTS()

SIZE(MEDIUM)
REQUIREMENTS(cpu:1)

PEERDIR(
    ydb/core/fq/libs/row_dispatcher/purecalc_compilation
    ydb/core/testlib/basics
    ydb/core/tx/datashard/ut_common
    ydb/core/tx/replication/ut_helpers
    ydb/core/tx/replication/ydb_proxy
    ydb/public/sdk/cpp/src/client/topic
    library/cpp/testing/unittest
)

SRCS(
    worker_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
