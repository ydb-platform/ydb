PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

PY_SRCS (
    conftest.py
)

TEST_SRCS(
    test_restarts.py
    test_analyze.py
)

SIZE(MEDIUM)
REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()

DEPENDS(
)

PEERDIR(
    ydb/tests/library
    ydb/tests/library/fixtures
    ydb/tests/oss/ydb_sdk_import
)

FORK_SUBTESTS()
SPLIT_FACTOR(5)

END()
