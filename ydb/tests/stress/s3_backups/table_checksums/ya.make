PY3_PROGRAM(table_checksums)

PY_SRCS(
    __main__.py
    workload.py
)

PEERDIR(
    contrib/python/grpcio
    ydb/public/sdk/python
    ydb/public/sdk/python/enable_v3_new_behavior
    ydb/tests/library/backup
    ydb/tests/stress/common
)

END()
