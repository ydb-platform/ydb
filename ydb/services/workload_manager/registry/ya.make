YQL_LIBRARY()

SRCS(
    databases_tracker.cpp
    pools_directory_tracker.cpp
    pools_tracker.cpp
    resource_pool_registry_actor.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/kqp/common/simple
    ydb/core/kqp/runtime/scheduler
    ydb/core/protos
    ydb/core/protos/schemeshard
    ydb/core/resource_pools
    ydb/core/scheme
    ydb/core/tx/scheme_board
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/library/actors/core
    ydb/services/workload_manager/common
)

END()

RECURSE_FOR_TESTS(
    ut
)
