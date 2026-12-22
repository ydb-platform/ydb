PY3_PROGRAM(workload_background_kv)

PY_SRCS(__main__.py)

PEERDIR(
    ydb/tests/stress/kv/workload
)

END()
