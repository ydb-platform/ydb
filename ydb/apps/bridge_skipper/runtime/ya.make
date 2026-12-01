LIBRARY()

SRCS(
    database_status.cpp
    diagnostics.cpp
    state_file.cpp
    ydb_clients.cpp
    skipper.cpp
)

PEERDIR(
    contrib/libs/yaml-cpp
    library/cpp/json
    library/cpp/openssl/crypto
    library/cpp/logger
    ydb/apps/bridge_skipper/config
    ydb/apps/bridge_skipper/domain
    ydb/library/actors/core
    ydb/library/actors/struct_log
    ydb/library/bridge
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/cms
    ydb/public/sdk/cpp/src/client/config
    ydb/public/sdk/cpp/src/client/discovery
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/monitoring
    ydb/public/sdk/cpp/src/client/proto
)

END()

RECURSE_FOR_TESTS(ut)
