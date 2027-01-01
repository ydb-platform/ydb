LIBRARY()

SRCS(
    gateway.cpp
    resource_pool_tracker.cpp
    workload_manager_state_actor.cpp
)

PEERDIR(
    library/cpp/threading/atomic_shared_ptr
    ydb/core/base
    ydb/core/cms/console/events
    ydb/core/kqp/common/simple
    ydb/core/kqp/runtime/scheduler
    ydb/core/protos
    ydb/core/resource_pools
    ydb/library/aclib
    ydb/library/actors/core
    ydb/services/metadata
    ydb/services/workload_manager
    ydb/services/workload_manager/classifiers
    ydb/services/workload_manager/common
    ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
