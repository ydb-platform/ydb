LIBRARY()

# Avoid llvm-symbolizer cache thrashing for large line-table-only ASan binaries.
IF (SANITIZER_TYPE == "address" AND DEBUGINFO_LINES_ONLY == "yes")
    NO_DEBUG_INFO()
ENDIF()

SRCS(
    actions.cpp
    grpc_connections.cpp
)

PEERDIR(
    library/cpp/threading/future/subscription
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/impl/executor
    ydb/public/sdk/cpp/src/client/impl/internal/db_driver_state
    ydb/public/sdk/cpp/src/client/impl/internal/plain_status
    ydb/public/sdk/cpp/src/client/impl/internal/rpc_request_settings
    ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime
    ydb/public/sdk/cpp/src/client/impl/stats
    ydb/public/sdk/cpp/src/client/resources
    ydb/public/sdk/cpp/src/client/types/exceptions
    ydb/public/sdk/cpp/src/client/types/executor
)

END()
