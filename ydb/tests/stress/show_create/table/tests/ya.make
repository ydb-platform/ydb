
PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(YDB_USE_IN_MEMORY_PDISKS=true)
ENV(STRESS_TEST_UTILITY="ydb/tests/stress/show_create/table/show_create_table")

TEST_SRCS(
    test_workload.py
)

REQUIREMENTS(ram:32 cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:32 cpu:2)
ENDIF()

SIZE(MEDIUM)

DEPENDS(
    ydb/apps/ydb
    ydb/tests/stress/show_create/table
)

PEERDIR(
    ydb/tests/stress/common
    ydb/tests/library
    ydb/tests/library/stress
    ydb/tests/stress/show_create/table/workload
)

END()
