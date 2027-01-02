UNITTEST_FOR(ydb/core/tx/columnshard)

FORK_SUBTESTS()

SPLIT_FACTOR(60)

IF (SANITIZER_TYPE == "thread" OR SANITIZER_TYPE == "memory")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    REQUIREMENTS(ram:16)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    library/cpp/json
    library/cpp/logger
    library/cpp/string_utils/base64
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/columnshard/hooks/abstract
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/conveyor_composite/service
    ydb/core/tx/long_tx_service/public
    ydb/core/tx/tx_proxy
    ydb/library/testlib/s3_recipe_helper
    ydb/public/lib/yson_value
    ydb/services/metadata
    yql/essentials/ast
)

YQL_LAST_ABI_VERSION()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/tools/s3_recipe/recipe.inc)

SRCS(
    ut_columnshard_deferred_portion_loading.cpp
    ut_columnshard_index_portions_by_last_key.cpp
    ut_columnshard_mediator_time.cpp
    ut_columnshard_prepare_deferred_portion_loading.cpp
    ut_columnshard_read_write.cpp
    ut_columnshard_truncate.cpp
    ut_not_proposed_transactions.cpp
    ut_read_locks.cpp
    ut_snapshot_ordering.cpp
    ut_snapshot_ordering_unit.cpp
    ut_scan_snapshot_guard_integration.cpp
    ut_normalizer.cpp
    ut_leaked_operations_normalizer.cpp
    ut_stale_backup_transactions_normalizer.cpp
    ut_columnshard_tier_recovery.cpp
    ut_backup.cpp
    ut_flow_control_manager.cpp
    ut_blob_cache.cpp
    ut_blob_cache_write_fill.cpp
)

END()
