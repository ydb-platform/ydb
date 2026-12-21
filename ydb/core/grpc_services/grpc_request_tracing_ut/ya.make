UNITTEST_FOR(ydb/core/grpc_services)

SIZE(MEDIUM)

PEERDIR(
    ydb/core/path_aliasing
    ydb/core/testlib/default
    ydb/core/testlib/grpc_request
)

YQL_LAST_ABI_VERSION()

SRCS(
    grpc_request_tracing_ut.cpp
)

END()
