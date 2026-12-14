LIBRARY()

SRCS(
    vdisk_leader_events.h
    vdisk_leader_participant.cpp
    vdisk_leader_participant.h
    vdisk_leader_peer_session.cpp
    vdisk_leader_peer_session.h
    vdisk_leader_quorum.h
    vdisk_leader_state.h
)

PEERDIR(
    ydb/core/base
    ydb/core/blobstorage/base
    ydb/core/blobstorage/groupinfo
    ydb/core/blobstorage/vdisk/common
    ydb/core/blobstorage/vdisk/metadata
    ydb/core/protos
    ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
