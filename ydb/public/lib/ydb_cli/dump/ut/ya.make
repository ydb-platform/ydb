UNITTEST_FOR(ydb/public/lib/ydb_cli/dump)

SIZE(SMALL)

SRCS(
    files_ut.cpp
    restore_secret_escaping_ut.cpp
    restore_compat_ut.cpp
)

PEERDIR(
    contrib/libs/grpc
    library/cpp/testing/common
    ydb/public/api/grpc
    ydb/public/lib/ydb_cli/dump
    ydb/public/lib/ydb_cli/dump/files
)

END()
