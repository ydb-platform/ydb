LIBRARY()

SRCS(
    endpoints.cpp
)

PEERDIR(
    contrib/libs/grpc
    library/cpp/monlib/metrics
    ydb/public/api/grpc
)

END()
