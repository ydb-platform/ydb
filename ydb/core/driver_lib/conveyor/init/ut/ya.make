UNITTEST()

SRCS(
    conveyor_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/conveyor/init
    ydb/core/driver_lib/service_initializer
    ydb/core/protos
    ydb/core/tx/conveyor_composite/usage
    ydb/library/actors/core
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
