UNITTEST_FOR(ydb/core/tx/columnshard/engines)

FORK_SUBTESTS()

SPLIT_FACTOR(60)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/base
    ydb/core/formats/arrow
    ydb/core/kqp/ut/common
    ydb/core/scheme
    ydb/core/tablet
    ydb/core/tablet_flat
    ydb/core/tablet_flat/test/libs/table
    ydb/core/tx/columnshard/counters
    ydb/core/tx/columnshard/engines/predicate
    yql/essentials/sql/pg_dummy
    yql/essentials/core/arrow_kernels/request
    ydb/core/testlib/default
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/columnshard/hooks/abstract
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/formats/arrow/accessor/abstract
    ydb/core/formats/arrow/program
    ydb/core/tx/columnshard/engines/storage/indexes/min_max
    ydb/core/tx/columnshard/engines/storage/indexes/bloom
    ydb/core/tx/columnshard/engines/storage/indexes/bloom_ngramm

    yql/essentials/udfs/common/json2
)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    REQUIREMENTS(ram:16)
ELSE()
    SIZE(MEDIUM)
ENDIF()

YQL_LAST_ABI_VERSION()

SRCS(
    ut_actualizer.cpp
    ut_program.cpp
    ut_snapshot_holders.cpp
    ut_scan_snapshot_guard.cpp
    ut_scan_actor.cpp
    ut_scan_cursor.cpp
    ut_script.cpp
    ut_minmax_index.cpp
    ut_bloom_ngram_size.cpp
    ut_index_absent_column.cpp
    ut_sync_portion_index_reuse.cpp
    ut_portion_blob_validation.cpp
    ut_written_portion.cpp
    ut_index_blob_size_limit.cpp
    ut_predicate_ranges_builder.cpp
    ut_index_info_schema_diff.cpp
<<<<<<< HEAD
=======
    ut_shared_schema_cache.cpp
    ut_bloom_ngram_size.cpp
<<<<<<< HEAD
>>>>>>> b10a9abbfad (B3: Columnshard start: reuse schema versions a sibling shard already built (#57158))
=======
    ut_loaded_key_ranges.cpp
<<<<<<< HEAD
>>>>>>> 28bd1718a2c (C1: Columnshard: a scan waits until the portions it reads are loaded (#57632))
=======
    ut_cleanup_tables.cpp
<<<<<<< HEAD
<<<<<<< HEAD
>>>>>>> 831ae8e2b00 (CS fast start: C3: cleanups and data sharing wait until the portions are loaded (#58931))
=======
=======
    ut_index_key_order.cpp
    ut_index_portions_by_last_key.cpp
>>>>>>> 454a7efe9c2 (CS fast start: C6: index of portions by their last key (#59917))
    ut_insert_write_id.cpp
<<<<<<< HEAD
>>>>>>> cbcd76eb966 (CS fast start: C5: insert write ids and uncommitted portions stop depending on loading every portion (#59338))
=======
    ut_shard_data_stats.cpp
<<<<<<< HEAD
>>>>>>> db771eb88f3 (CS fast start: C8: consolidate ColumnShard portion statistics (#60772))
=======
    ut_blob_manager_deletion.cpp
>>>>>>> 3d2d1068ae6 (CS fast start: C10: persist the essential statistics of the shard (#61318))
    helper.cpp
)

END()