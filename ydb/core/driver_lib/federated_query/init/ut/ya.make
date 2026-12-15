UNITTEST()

SRCS(
    federated_query_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/federated_query/init
    ydb/core/driver_lib/service_initializer
    ydb/core/fq/libs/config/protos
    ydb/core/grpc_services
    ydb/core/protos
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
