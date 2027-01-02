LIBRARY()

SRCS(
    config.cpp
    counters.cpp
    endpoint.cpp
    request_tracker.cpp
    target.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/blockstore/libs/common
    ydb/core/nbs/cloud/blockstore/libs/service
    ydb/core/nbs/cloud/storage/core/libs/diagnostics
    ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/common
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api
    library/cpp/monlib/dynamic_counters
)

END()

RECURSE_FOR_TESTS(
    ut
)
