UNITTEST_FOR(ydb/core/blobstorage/vdisk/metadata)

SIZE(SMALL)

PEERDIR(
    ydb/core/blobstorage/groupinfo
    ydb/core/blobstorage/pdisk
    ydb/core/blobstorage/vdisk/common
    ydb/core/testlib/default
)

SRCS(
    metadata_actor_ut.cpp
)

END()
