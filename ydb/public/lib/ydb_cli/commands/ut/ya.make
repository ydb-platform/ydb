UNITTEST_FOR(ydb/public/lib/ydb_cli/commands)

PEERDIR(
    library/cpp/json
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
)

SRCS(
    benchmark_ut.cpp
    bridge_list_ut.cpp
    bridge_ut.cpp
    database_ut.cpp
    cluster_ut.cpp
    maintenance_ut.cpp
    scheme_ut.cpp
    oidc_credentials_ut.cpp
    completion_ut.cpp
    embedded_client_ut.cpp
    import_file_ut.cpp
    table_rpc_ut.cpp
    tablet_ut.cpp
    workload_stats_loop_ut.cpp
)

END()
