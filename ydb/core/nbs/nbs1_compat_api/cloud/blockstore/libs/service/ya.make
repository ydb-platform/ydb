LIBRARY()

SRCS(
    request.cpp
    request_helpers.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/blockstore/libs/service
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/common
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
    ydb/core/nbs/cloud/storage/core/libs/common

    library/cpp/threading/future
)

END()
