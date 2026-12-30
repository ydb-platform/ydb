PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_USE_IN_MEMORY_PDISKS=true)
ENV(YDB_TEST_PATH="ydb/tests/stress/replication_checksum/replication_checksum")

TEST_SRCS(
    test_workload.py
)

SIZE(MEDIUM)
REQUIREMENTS(ram:8 cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(ram:8 cpu:4)
ENDIF()

DEPENDS(
    ydb/tests/stress/replication_checksum
)

PEERDIR(
    ydb/tests/library
    ydb/tests/library/replication
    ydb/tests/library/stress
)

END()
