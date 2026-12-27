LIBRARY()

SRCS(
    initializers.h
    long_tx_service.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/tx/long_tx_service
    ydb/core/tx/long_tx_service/public
    ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
