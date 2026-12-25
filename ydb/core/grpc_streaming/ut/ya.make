UNITTEST_FOR(ydb/core/grpc_streaming)

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    grpc_streaming_ut.cpp
)

PEERDIR(
    ydb/public/sdk/cpp/src/library/grpc/client
    ydb/core/grpc_streaming/ut/grpc
    ydb/core/testlib/default
    ydb/library/testlib/common
)

YQL_LAST_ABI_VERSION()

END()
