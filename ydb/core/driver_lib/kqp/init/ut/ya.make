UNITTEST()

SRCS(
    kqp_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/kqp/init
    ydb/core/driver_lib/service_initializer
    ydb/core/driver_lib/workload_manager/init
    ydb/core/kqp/common/simple
    ydb/core/kqp/common/warmup
    ydb/core/protos
    ydb/library/actors/core
    ydb/services/scheme_secret
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
