UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()
SPLIT_FACTOR(5)

TIMEOUT(600)

SIZE(MEDIUM)

PEERDIR(
    ydb/core/base
    ydb/core/kqp/ut/common
    ydb/core/tx/mediator
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/tx/time_cast
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
)

SRCS(
    ut_consistent_copy_tables.cpp
)

YQL_LAST_ABI_VERSION()

END()
