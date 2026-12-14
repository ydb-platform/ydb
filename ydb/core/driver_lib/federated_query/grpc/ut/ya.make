UNITTEST_FOR(ydb/core/driver_lib/federated_query/grpc)

SRCS(
    grpc_factory_ut.cpp
)

PEERDIR(
    library/cpp/monlib/dynamic_counters
    ydb/services/fq
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
