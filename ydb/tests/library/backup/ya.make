PY3_LIBRARY()

PY_SRCS(
    __init__.py
)

PEERDIR(
    contrib/python/boto3
    contrib/python/grpcio
    ydb/public/api/grpc
    ydb/public/api/protos
)

END()
