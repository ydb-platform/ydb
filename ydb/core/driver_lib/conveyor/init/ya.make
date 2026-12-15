LIBRARY()

SRCS(
    conveyor.cpp
    initializers.h
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/protos
    ydb/core/tx/conveyor_composite/common/config
    ydb/core/tx/conveyor_composite/service
    ydb/core/tx/conveyor_composite/usage
    ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
