LIBRARY()

PEERDIR(
    ydb/core/tx/columnshard/engines/storage/indexes/portions
    ydb/core/tx/columnshard/engines/storage/indexes/bloom
    ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
    ydb/core/tx/columnshard/engines/storage/indexes/skip_index
    ydb/core/tx/columnshard/engines/storage/indexes/categories_bloom
    ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm
    ydb/core/tx/columnshard/engines/storage/indexes/max
    ydb/core/tx/columnshard/engines/storage/indexes/min_max
    ydb/core/tx/columnshard/engines/storage/indexes/count_min_sketch
    ydb/core/tx/columnshard/engines/storage/indexes/helper
)

END()

RECURSE_FOR_TESTS(
    bits_storage
<<<<<<< HEAD
=======
    bloom
    bloom_ngramm
>>>>>>> 5101246e784 (YDBBUGS-1415: Rebuild incompatible bloom index chunks (#58401))
    helper
    portions
)
