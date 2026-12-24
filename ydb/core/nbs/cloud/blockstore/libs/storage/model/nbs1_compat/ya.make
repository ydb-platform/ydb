LIBRARY()

SRCS(
    classic_volume.cpp
    mount_validation.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/protos
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/public/api/protos
    ydb/core/protos
)

END()
