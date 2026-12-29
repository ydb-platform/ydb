LIBRARY()

SRCS(
    config.cpp
    service.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/blockstore/libs/icv2/data
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/cloud/storage/core/libs/diagnostics
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake
    ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    ydb/core/nbs/cloud/storage/core/libs/icv2/transport
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
    ydb/core/protos
    ydb/library/actors/interconnect
    library/cpp/monlib/dynamic_counters
)

END()

RECURSE_FOR_TESTS(
    ut
)
