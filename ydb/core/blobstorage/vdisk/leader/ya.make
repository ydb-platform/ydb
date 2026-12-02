LIBRARY()

SRCS(
    vdisk_leader_events.h
    vdisk_leader_quorum.h
)

PEERDIR(
    ydb/core/base
    ydb/core/blobstorage/base
    ydb/core/blobstorage/groupinfo
    ydb/core/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
