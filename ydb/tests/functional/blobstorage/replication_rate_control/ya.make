PY3TEST()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

TEST_SRCS(
    test_replication_rate_control.py
)

SIZE(MEDIUM)
REQUIREMENTS(ram:20 cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:20 cpu:4)
ENDIF()

PEERDIR(
    ydb/tests/library
    ydb/tests/library/clients
)

END()
