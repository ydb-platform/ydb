LIBRARY()

SRCS(
    grpc_service.cpp
    private_grpc.cpp
)

PEERDIR(
    ydb/core/fq/libs/grpc
    ydb/core/grpc_services
    ydb/core/grpc_services/base
    ydb/library/actors/core
    ydb/library/grpc/server
    ydb/library/protobuf_printer
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
)

END()
