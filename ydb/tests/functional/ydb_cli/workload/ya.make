PY3TEST()

TEST_SRCS(
    test_canonical_comparison.py
    test_clean.py
    test_default_path.py
)

FORK_TEST_FILES()

REQUIREMENTS(ram:16 cpu:1)
IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_ENABLE_COLUMN_TABLES="true")
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(NO_KUBER_LOGS="yes")
ENV(WAIT_CLUSTER_ALIVE_TIMEOUT="60")

DEPENDS(ydb/apps/ydb)
PEERDIR(ydb/tests/functional/tpc/lib)
DATA(arcadia/ydb/tests/functional/clickbench/data/hits.csv)

END()

RECURSE_FOR_TESTS(external_s3)
