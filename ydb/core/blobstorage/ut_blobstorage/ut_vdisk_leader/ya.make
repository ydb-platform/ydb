UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

SIZE(MEDIUM)

SRCS(
    vdisk_leader.cpp
)

PEERDIR(
    ydb/core/blobstorage/ut_blobstorage/lib
    ydb/core/blobstorage/vdisk/leader
)

END()
