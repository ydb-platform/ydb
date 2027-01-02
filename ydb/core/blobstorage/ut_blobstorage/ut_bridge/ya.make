UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

    SIZE(MEDIUM)

    FORK_SUBTESTS()

    SRCS(
        bridge_get.cpp
    )

    PEERDIR(
        ydb/core/blobstorage/bridge/proxy
        ydb/core/blobstorage/bridge/syncer
        ydb/core/blobstorage/ut_blobstorage/lib
    )

END()

