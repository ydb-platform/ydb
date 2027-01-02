LIBRARY()

SRCS(
    handshake.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake/protos
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    library/cpp/threading/future
    library/cpp/time_provider
)

END()

RECURSE_FOR_TESTS(
    ut
)
