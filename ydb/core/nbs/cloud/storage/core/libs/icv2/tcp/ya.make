LIBRARY()

SRCS(
    address_resolver.cpp
    connector.cpp
    listener.cpp
    socket_helpers.cpp
    socket_worker.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/actors
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/cloud/storage/core/libs/uds
    ydb/library/actors/interconnect
    library/cpp/threading/future
    library/cpp/time_provider
)

END()

RECURSE_FOR_TESTS(
    ut
)
