UNITTEST_FOR(ydb/core/backup/common)

SRCS(
    encryption_ut.cpp
    metadata_ut.cpp
    workload_manager_ut.cpp
)

DATA(arcadia/ydb/core/backup/common/ut/data/workload_manager)

PEERDIR(
    library/cpp/testing/common
    ydb/public/lib/ydb_cli/dump/files
)

END()
