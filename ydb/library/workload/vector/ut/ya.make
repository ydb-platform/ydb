UNITTEST_FOR(ydb/library/workload/vector)

SRCS(
    file_import_ut.cpp
    float8_ut.cpp
    index_ddl_ut.cpp
    int4_ut.cpp
)

PEERDIR(
    library/cpp/getopt
    library/cpp/testing/common
    ydb/public/api/grpc
    ydb/public/lib/ydb_cli/import
)

END()
