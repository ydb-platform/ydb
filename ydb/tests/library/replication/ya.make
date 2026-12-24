PY3_LIBRARY()

PY_SRCS(
    checksum.py
)

PEERDIR(
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
    ydb/public/sdk/python
    ydb/public/sdk/python/enable_v3_new_behavior
)

END()
