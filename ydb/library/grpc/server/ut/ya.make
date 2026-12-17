UNITTEST_FOR(ydb/library/grpc/server)

SIZE(MEDIUM)

PEERDIR(
    contrib/libs/openssl
    ydb/library/actors/interconnect/ut/lib/tls
    ydb/library/grpc/server
)

SRCS(
    grpc_response_ut.cpp
    grpc_server_tls_ut.cpp
    stream_adaptor_ut.cpp
)

END()

