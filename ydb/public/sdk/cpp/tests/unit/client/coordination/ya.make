UNITTEST()

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    util
    ydb/public/api/grpc
    ydb/public/sdk/cpp/src/client/coordination
    ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections
)

SRCS(
    coordination_ut.cpp
    distributed_lock_ut.cpp
)

END()
