UNITTEST_FOR(ydb/core/tx/columnshard/engines/changes/compaction/dictionary)

SIZE(SMALL)

PEERDIR(
    ydb/core/formats/arrow/accessor/composite
    ydb/core/formats/arrow/accessor/dictionary
    ydb/core/formats/arrow/accessor/plain
    ydb/core/tx/columnshard/counters
    ydb/core/tx/columnshard/engines
    ydb/core/tx/columnshard/test_helper
    yql/essentials/sql/pg_dummy
    yql/essentials/udfs/common/json2
)

YQL_LAST_ABI_VERSION()

SRCS(
    merger_ut.cpp
)

END()
