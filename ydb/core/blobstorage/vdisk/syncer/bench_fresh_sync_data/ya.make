PROGRAM(bench_fresh_sync_data)

SRCS(main.cpp)

PEERDIR(
    ydb/apps/version
    ydb/core/blobstorage/vdisk/hulldb
    ydb/core/blobstorage/vdisk/hulldb/fresh
    ydb/core/blobstorage/vdisk/synclog
    ydb/core/blobstorage/vdisk/syncer
)

END()
