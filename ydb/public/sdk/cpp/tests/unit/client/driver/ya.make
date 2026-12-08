UNITTEST()

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

FORK_SUBTESTS()

PEERDIR(
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/impl/observability
    ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections
    ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/types/credentials/oidc
    ydb/public/sdk/cpp/src/library/grpc/client
)

SRCS(
    channel_retirement_ut.cpp
    discovery_ut.cpp
    driver_ut.cpp
)

END()
