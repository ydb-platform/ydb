PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

TEST_SRCS(
    test_workload.py
    test_secondary_index.py
)

REQUIREMENTS(ram:32 cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:32 cpu:2)
ENDIF()

SIZE(MEDIUM)

DEPENDS(
    ydb/tests/stress/oltp_workload
    ydb/tests/tools/idx_test
)

PEERDIR(
    ydb/tests/library
    ydb/tests/library/stress
    ydb/tests/stress/oltp_workload/workload
    ydb/tests/stress/common
)


END()

RECURSE_FOR_TESTS(
    soak
)
