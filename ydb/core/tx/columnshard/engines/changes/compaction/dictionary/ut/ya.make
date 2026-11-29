UNITTEST_FOR(ydb/core/tx/columnshard/engines/changes/compaction/dictionary)

SIZE(SMALL)

PEERDIR(
    ydb/core/tx/columnshard/engines
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/columnshard/counters
    ydb/core/formats/arrow/accessor/composite
    ydb/core/formats/arrow/accessor/dictionary
    ydb/core/formats/arrow/accessor/plain
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_logic.cpp
)

END()
