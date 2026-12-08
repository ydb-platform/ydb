LIBRARY()

SRCS(
    endpoints.cpp
)

PEERDIR(
    ydb/public/sdk/cpp/src/library/grpc/client
    contrib/libs/grpc
    library/cpp/monlib/metrics
    ydb/public/api/grpc
)

END()
