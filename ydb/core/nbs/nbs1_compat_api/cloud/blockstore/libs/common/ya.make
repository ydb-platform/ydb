LIBRARY()

SRCS(
    iovector.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
)

END()
