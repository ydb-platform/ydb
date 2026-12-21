PY3TEST()

SIZE(SMALL)

PY_SRCS(
    TOP_LEVEL
    ydb/tests/stability/tests/all_workloads.py
)

TEST_SRCS(
    test_all_workloads.py
)

PEERDIR(
    ydb/tests/library
)

END()
