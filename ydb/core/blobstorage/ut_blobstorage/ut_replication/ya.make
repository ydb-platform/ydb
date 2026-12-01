UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

FORK_SUBTESTS()

SIZE(LARGE)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)

SRCS(
    replication.cpp
    replication_huge.cpp
<<<<<<< HEAD
=======
    replication_generation.cpp
    recover_lost_data_generation.cpp
    recover_lost_data_restart.cpp
    rolling_wipe.cpp
>>>>>>> 00287b5e886 (Fix lost EvBlock after rolling VDisk wipe (#60864))
)

PEERDIR(
    ydb/core/blobstorage/ut_blobstorage/lib
)

END()
