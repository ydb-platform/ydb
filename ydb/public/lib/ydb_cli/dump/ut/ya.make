UNITTEST_FOR(ydb/public/lib/ydb_cli/dump)

SIZE(SMALL)

SRCS(
    files_ut.cpp
    restore_compat_ut.cpp
    restore_import_data_ut.cpp
)

PEERDIR(
    ydb/public/api/protos
    ydb/public/lib/ydb_cli/dump
    ydb/public/lib/ydb_cli/dump/files
)

END()
