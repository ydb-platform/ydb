UNITTEST_FOR(ydb/core/config/init)

SRCS(
    init_ut.cpp
    yaml_config_helpers_ut.cpp
)

PEERDIR(
    contrib/libs/grpc
    ydb/core/config/init
    ydb/public/api/grpc
    ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections
    ydb/public/sdk/cpp/src/client/resources
    yql/essentials/sql/pg_dummy
    yql/essentials/public/udf/service/stub
)

YQL_LAST_ABI_VERSION()

END()
