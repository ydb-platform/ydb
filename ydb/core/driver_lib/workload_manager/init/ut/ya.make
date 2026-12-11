UNITTEST()

SRCS(
    workload_manager_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/driver_lib/workload_manager/init
    ydb/core/protos
    ydb/library/actors/core
    ydb/services/workload_manager/actors
    ydb/services/workload_manager/service
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
