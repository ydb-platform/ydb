PY3_PROGRAM(replication_checksum)

PY_SRCS(
    __main__.py
)

PEERDIR(
    ydb/tests/stress/replication_checksum/workload
)

END()

RECURSE_FOR_TESTS(
    tests
)
