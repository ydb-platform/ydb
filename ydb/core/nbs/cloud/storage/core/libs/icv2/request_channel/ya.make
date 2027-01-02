LIBRARY()

SRCS(
    request_channel.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    ydb/core/nbs/cloud/storage/core/libs/icv2/transport
    ydb/library/actors/core
    ydb/library/actors/interconnect
    library/cpp/threading/future
)

END()

RECURSE_FOR_TESTS(
    ut
)
