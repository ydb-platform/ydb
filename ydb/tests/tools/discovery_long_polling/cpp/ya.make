PROGRAM(lp-cpp)

SRCS(main.cpp)

PEERDIR(
    contrib/libs/grpc
    library/cpp/string_utils/base64
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/driver
)

END()
