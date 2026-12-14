LIBRARY()

SRCS(
    export.cpp
    out.cpp
)

GENERATE_ENUM_SERIALIZATION(ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h)

PEERDIR(
    ydb/public/sdk/cpp/src/client/impl/internal/scheme_helpers
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/common_client/impl
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/types/operation
)

END()
