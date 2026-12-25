PY3_PROGRAM(oltp_workload)

PY_SRCS(
    __main__.py
)

BUNDLE(
    ydb/tests/tools/idx_test NAME idx_test
)
RESOURCE(idx_test idx_test)

PEERDIR(
    ydb/tests/stress/common
    ydb/tests/stress/oltp_workload/workload
)

END()

RECURSE_FOR_TESTS(
    tests
)
