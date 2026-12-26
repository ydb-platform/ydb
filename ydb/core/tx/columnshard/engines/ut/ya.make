UNITTEST_FOR(ydb/core/tx/columnshard/engines)

# Discard .debug_aranges to avoid DWARF32 relocation overflow.
# mold cannot parse SECTIONS-based scripts; builds with USE_MOLD_LINKER rely on
# -gdwarf-5 -fdebug-types-section keeping .debug_info under the 4 GB DWARF32 limit.
IF (OS_LINUX AND NOT USE_MOLD_LINKER)
    LINKER_SCRIPT(${ARCADIA_ROOT}/ydb/apps/ydbd/strip_debug.ld)
ENDIF()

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
    ydb/core/tx/columnshard/engines/storage/indexes/bits_storage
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
    ut_cs_scan_stats.cpp
    ut_minmax_index.cpp
    ut_index_absent_column.cpp
    ut_sync_portion_index_reuse.cpp
    ut_portion_blob_validation.cpp
    ut_written_portion.cpp
    ut_index_blob_size_limit.cpp
    ut_predicate_ranges_builder.cpp
    ut_index_info_schema_diff.cpp
    ut_shared_schema_cache.cpp
    ut_loaded_key_ranges.cpp
    ut_cleanup_tables.cpp
    ut_data_locks.cpp
    ut_index_key_order.cpp
    ut_index_portions_by_last_key.cpp
    ut_insert_write_id.cpp
    ut_shard_data_stats.cpp
    ut_blob_manager_deletion.cpp
    helper.cpp
)

END()
