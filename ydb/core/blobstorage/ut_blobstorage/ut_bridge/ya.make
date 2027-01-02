UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

    SIZE(MEDIUM)

    FORK_SUBTESTS()

    SRCS(
        bridge_block_quorum.cpp
        bridge_get.cpp
    )

    PEERDIR(
        ydb/core/blobstorage/bridge/syncer
        ydb/core/blobstorage/ut_blobstorage/lib
    )

END()

