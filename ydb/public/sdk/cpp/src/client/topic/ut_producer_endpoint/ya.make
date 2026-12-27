UNITTEST_FOR(ydb/public/sdk/cpp/src/client/topic)

FORK_SUBTESTS()

SRCS(
    endpoint_ut.cpp
    producer_shared_pool_ut.cpp
)

PEERDIR(
    ydb/public/api/grpc
)

END()
