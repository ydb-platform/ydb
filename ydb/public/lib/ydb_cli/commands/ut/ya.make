UNITTEST_FOR(ydb/public/lib/ydb_cli/commands)

PEERDIR(
    library/cpp/json
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
)

SRCS(
    bridge_ut.cpp
    cluster_ut.cpp
    database_read_only_ut.cpp
    oidc_credentials_ut.cpp
    completion_ut.cpp
)

END()
