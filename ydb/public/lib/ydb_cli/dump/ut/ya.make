UNITTEST_FOR(ydb/public/lib/ydb_cli/dump)

SIZE(SMALL)

SRCS(
    restore_compat_ut.cpp
    restore_external_data_source_ut.cpp
)

PEERDIR(
    contrib/libs/grpc
    library/cpp/testing/common
    ydb/public/api/grpc
    ydb/public/lib/ydb_cli/dump
)

END()
