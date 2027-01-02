LIBRARY()

SRCS(
    bootstrap.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/blockstore/libs/icv2/service
    ydb/core/nbs/cloud/blockstore/libs/nbs_frontend
    ydb/core/nbs/cloud/blockstore/libs/vhost
    ydb/core/nbs/cloud/blockstore/config
    ydb/core/nbs/cloud/storage/core/libs/common
    ydb/core/protos
    library/cpp/monlib/dynamic_counters
)

END()
