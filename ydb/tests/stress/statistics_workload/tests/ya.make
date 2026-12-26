PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_ENABLE_COLUMN_TABLES="true")
ENV(YDB_WORKLOAD_PATH="ydb/tests/stress/statistics_workload/statistics_workload")

TEST_SRCS(
    test_workload.py
    test_row_count.py
)

REQUIREMENTS(ram:32 cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:32 cpu:2)
ENDIF()

SIZE(MEDIUM)

DEPENDS(
    ydb/tests/stress/statistics_workload
)

PEERDIR(
    ydb/tests/stress/statistics_workload/workload
    ydb/tests/library
    ydb/tests/library/fixtures
    ydb/tests/library/stress
    ydb/tests/stress/common
)

END()
