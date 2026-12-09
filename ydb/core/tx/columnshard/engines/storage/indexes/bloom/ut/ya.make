UNITTEST_FOR(ydb/core/tx/columnshard/engines/storage/indexes/bloom)

SRCS(
    bloom_ut.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/formats/arrow
    ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
    ydb/core/tx/columnshard/test_helper
    yql/essentials/sql/pg_dummy
    yql/essentials/types/binary_json
)

END()
