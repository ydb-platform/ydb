UNITTEST_FOR(ydb/public/sdk/cpp/src/client/topic)

FORK_SUBTESTS()

SRCS(
    endpoint_ut.cpp
    write_session_flush_ut.cpp
)

PEERDIR(
    ydb/public/api/grpc
)

END()
