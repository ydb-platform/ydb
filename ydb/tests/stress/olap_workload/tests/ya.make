PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_ENABLE_COLUMN_TABLES="true")
ENV(YDB_WORKLOAD_PATH="ydb/tests/stress/olap_workload/olap_workload")

TEST_SRCS(
    test_workload.py
    test_move_data.py
)

REQUIREMENTS(ram:32 cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:32 cpu:4)
ENDIF()

SIZE(MEDIUM)

DEPENDS(
    ydb/tests/stress/olap_workload
)

PEERDIR(
    ydb/tests/library
    ydb/tests/library/fixtures
    ydb/tests/library/stress
    ydb/tests/olap/common
    ydb/tests/stress/common
)

END()
