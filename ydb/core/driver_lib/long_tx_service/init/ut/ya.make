UNITTEST()

SRCS(
    long_tx_service_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/long_tx_service/init
    ydb/core/driver_lib/service_initializer
    ydb/core/protos
    ydb/core/tx/long_tx_service/public
    ydb/library/actors/core
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
