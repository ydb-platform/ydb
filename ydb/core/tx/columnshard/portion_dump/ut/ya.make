UNITTEST_FOR(ydb/core/tx/columnshard/portion_dump)

SIZE(MEDIUM)

PEERDIR(
    ydb/core/tx/columnshard/test_helper
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_portion_dump.cpp
)

END()
