PY3_LIBRARY()

PY_SRCS(
    __init__.py
)

PEERDIR(
    ydb/public/sdk/python
    ydb/tests/library/replication
    ydb/tests/stress/common
)

END()
