UNITTEST_FOR(ydb/core/tablet_flat)

FORK_SUBTESTS()

SIZE(MEDIUM)

IF (SANITIZER_TYPE)
    REQUIREMENTS(ram:32 cpu:4)
ELSE()
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    ../cache/ut/cache_accounting_ut.cpp
    ../cache/ut/cache_cyclic_buffer_ut.cpp
    ../cache/ut/cache_space_ut.cpp
    flat_cxx_database_ut.cpp
    ut_db_iface.cpp
    ut_db_scheme.cpp
    flat_executor_ut.cpp
    flat_executor_alter_ut.cpp
    flat_executor_database_ut.cpp
    flat_executor_gclogic_ut.cpp
    flat_executor_leases_ut.cpp
    flat_executor_tiering_adjacent_ut.cpp
    flat_executor_tiering_concurrency_ut.cpp
    flat_executor_tiering_versions_ut.cpp
    flat_range_cache_ut.cpp
    flat_row_versions_ut.cpp
    flat_table_part_ut.cpp
    flat_test_db.h
    flat_test_db.cpp
    flat_test_db_helpers.h
    shared_cache_btree_walk_ut.cpp
    shared_cache_s3fifo_ut.cpp
    shared_cache_tiered_ut.cpp
    shared_handle_ut.cpp
    ut_btree_index_nodes.cpp
    ut_btree_index_iter_charge.cpp
    ut_page_read_env.cpp
    ut_self.cpp
    ut_iterator.cpp
    ut_key_blocks.cpp
    ut_memtable.cpp
    ut_memtable_memory.cpp
    ut_sausage.cpp
    ut_sausage_meta_cache.cpp
    ut_stat.cpp
    ut_comp_gen.cpp
    ut_compaction.cpp
    ut_compaction_context.cpp
    ut_compaction_levels.cpp
    ut_compaction_logic.cpp
    ut_compaction_router.cpp
    ut_compaction_tiering.cpp
    ut_compaction_outputs.cpp
    ut_compaction_fulltext.cpp
    ut_compaction_multi.cpp
    ut_direct_part.cpp
    ut_datetime.cpp
    ut_db_mon.cpp
    ut_decimal.cpp    
    ut_charge.cpp
    ut_part.cpp
    ut_part_layout.cpp
    ut_part_multi.cpp
    ut_proto.cpp
    ut_pages.cpp
    ut_redo.cpp
    ut_rename_table_column.cpp
    ut_rowlocks.cpp
    ut_other.cpp
    ut_forward.cpp
    ut_screen.cpp
    ut_bloom.cpp
    ut_shared_sausagecache.cpp
    ut_shared_sausagecache_actor.cpp
    ut_slice.cpp
    ut_slice_loader.cpp
    ut_tier_predicate.cpp
    ut_vacuum.cpp
    ut_versions.cpp
    ut_scan_delta.cpp
    ut_scan_source.cpp
    ut_backup.cpp
)

RESOURCE(
    ../test/data/002_full_part.pages abi/002_full_part.pages
    ../test/data/008_basics_db.redo abi/008_basics_db.redo
)

PEERDIR(
    yql/essentials/types/binary_json
    library/cpp/resource
    ydb/core/scheme
    ydb/core/tablet_flat/test/libs/exec
    ydb/core/tablet_flat/test/libs/table
    ydb/core/testlib/default
    yql/essentials/public/udf/service/exception_policy
)

END()
