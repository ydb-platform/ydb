UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(33)
ENDIF()

SIZE(MEDIUM)

SRCS(
    full_sync_tail.cpp
    phantom_blobs.cpp
)

PEERDIR(
    ydb/core/blobstorage/ut_blobstorage/lib
)

END()
