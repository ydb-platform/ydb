LIBRARY()

SRCS(
    vdisk_leader_events.h
)

PEERDIR(
    ydb/core/base
    ydb/core/blobstorage/base
    ydb/core/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
