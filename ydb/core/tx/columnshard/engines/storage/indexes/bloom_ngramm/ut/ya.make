UNITTEST_FOR(ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm)

SRCS(
    ut_bloom_ngram_size.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/formats/arrow
    ydb/core/formats/arrow/accessor/plain
    ydb/core/local_indexes/bloom
    ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
    ydb/core/tx/columnshard/test_helper
    yql/essentials/sql/pg_dummy
)

END()
