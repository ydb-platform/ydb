PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")

FORK_TEST_FILES()
FORK_TESTS()
FORK_SUBTESTS()
SPLIT_FACTOR(10)

TEST_SRCS(
    test_simple_reader.py
    test_table_schema_compatibility.py
    test_workload_manager.py
    test_statistics.py
    test_compact.py
    test_btree_v2_rollback.py
    test_in_memory.py
    test_snapshot_retention.py
)

PY_SRCS(
    ${ARCADIA_ROOT}/ydb/core/tablet_flat/protos/flat_table_part.proto=ydb.core.tablet_flat.protos.flat_table_part
)

SIZE(LARGE)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:4 ram:72)
ELSE()
    REQUIREMENTS(cpu:4 ram:48)
ENDIF()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)

DEPENDS(
    ydb/tests/library/compatibility/binaries
    ydb/apps/ydb
)

PEERDIR(
    contrib/python/requests
    ydb/core/protos
    ydb/core/scheme/protos
    ydb/tests/library
    ydb/tests/datashard/lib
    ydb/tests/library/compatibility
    ydb/tests/library/snapshot_retention
    ydb/tests/library/snapshot_retention/workload
)

END()
