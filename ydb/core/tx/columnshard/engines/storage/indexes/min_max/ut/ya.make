UNITTEST_FOR(ydb/core/tx/columnshard/engines/storage/indexes/min_max)

SRCS(
    ut_minmax_index.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/formats/arrow/accessor/abstract
    ydb/core/tx/columnshard/engines/scheme
    ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor
    ydb/core/tx/columnshard/test_helper
    yql/essentials/sql/pg_dummy
)

END()
