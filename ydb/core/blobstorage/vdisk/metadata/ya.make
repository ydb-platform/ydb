LIBRARY()

PEERDIR(
    ydb/library/actors/core
    ydb/core/blobstorage/groupinfo
    ydb/core/blobstorage/vdisk/common
)

SRCS(
    metadata_actor.cpp
    metadata_actor.h
)

END()

RECURSE_FOR_TESTS(
    ut
)
