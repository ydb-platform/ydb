LIBRARY()

SRCS(
    initializers.h
    workload_manager.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/library/actors/core
    ydb/services/workload_manager
    ydb/services/workload_manager/actors
    ydb/services/workload_manager/registry
    ydb/services/workload_manager/service
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
