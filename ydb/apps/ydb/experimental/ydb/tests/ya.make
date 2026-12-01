PY3TEST()

SRCDIR(ydb/tests/functional/ydb_cli)

TEST_SRCS(
    conftest.py
    test_interactive_transactions.py
    test_ydb_experimental.py
    test_ydb_topic_deferred_publish.py
)

PY_SRCS(
    NAMESPACE ydb.tests.functional.ydb_cli
    ydb_cli_helpers.py
    ydb_cli_interactive_helpers.py
)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/experimental/ydb/ydb")
DEPENDS(ydb/apps/ydb/experimental/ydb)

PEERDIR(
    contrib/python/pexpect
    contrib/python/PyYAML
    ydb/tests/library
    ydb/tests/library/fixtures
    ydb/tests/oss/canonical
    ydb/tests/oss/ydb_sdk_import
)

FORK_TEST_FILES()
FORK_SUBTESTS()
SPLIT_FACTOR(5)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

END()

RECURSE(federated_query)
