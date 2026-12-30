GTEST()

SRCS(
    export_ut.cpp
)

PEERDIR(
    contrib/libs/grpc
    ydb/public/api/grpc
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/export
    ydb/public/sdk/cpp/src/client/impl/internal/make_request
)

END()
