UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

FORK_SUBTESTS()

SIZE(LARGE)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)

SRCS(
    replication.cpp
    replication_huge.cpp
    replication_generation.cpp
    recover_lost_data_generation.cpp
    recover_lost_data_restart.cpp
    recovery_epoch.cpp
)

PEERDIR(
    ydb/core/blobstorage/ut_blobstorage/lib
)

END()
