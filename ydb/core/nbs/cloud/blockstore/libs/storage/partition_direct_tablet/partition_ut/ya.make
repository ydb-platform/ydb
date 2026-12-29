UNITTEST_FOR(ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet)

FORK_SUBTESTS()

REQUIREMENTS(ram:32 cpu:1)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    bsc_proxy_ut.cpp
    deleted_ddisk_storage_ut.cpp
    part_database_ut.cpp
    partition_direct_ut.cpp
    partition_stub_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/blobstorage/ut_blobstorage/lib
    ydb/core/protos
    ydb/core/testlib
    ydb/core/testlib/basics
)

END()
