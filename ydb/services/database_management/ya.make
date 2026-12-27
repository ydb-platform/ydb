LIBRARY()

SRCS(
    grpc_service.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/discovery
    ydb/core/grpc_services
    ydb/core/grpc_services/base
    ydb/core/tx/tx_proxy
    ydb/library/grpc/server
    ydb/public/api/grpc/draft
)

END()
