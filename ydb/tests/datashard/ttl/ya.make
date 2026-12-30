PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

FORK_SUBTESTS()

SPLIT_FACTOR(36)

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

TEST_SRCS(
    test_ttl.py

)

PEERDIR(
    ydb/tests/datashard/lib
    ydb/tests/sql/lib
)

DEPENDS(
    ydb/apps/ydb
)

END()
