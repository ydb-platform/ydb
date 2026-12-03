PY3TEST()
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

PY_SRCS(fixtures.py)

TEST_SRCS(
    test_local_nemesis.py
    test_workload.py
)

REQUIREMENTS(ram:32 cpu:2)


SIZE(MEDIUM)

DEPENDS(
    ydb/tests/stability/nemesis
)

PEERDIR(
    contrib/python/psutil
    contrib/python/requests
    library/python/port_manager
    ydb/tests/library
    ydb/tests/library/stress
    ydb/tests/library/wardens
    ydb/tests/stability/nemesis
    ydb/tests/stress/simple_queue/workload
)


END()
