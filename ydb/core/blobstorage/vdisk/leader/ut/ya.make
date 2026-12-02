UNITTEST_FOR(ydb/core/blobstorage/vdisk/leader)

SIZE(SMALL)

SRCS(
    leader_election_compatibility_ut.cpp
    vdisk_leader_events_ut.cpp
    vdisk_leader_quorum_ut.cpp
)

PEERDIR(
    ydb/core/blobstorage/groupinfo
    ydb/core/blobstorage/vdisk/common
    ydb/core/protos
)

END()
