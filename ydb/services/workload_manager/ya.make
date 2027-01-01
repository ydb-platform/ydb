LIBRARY()

SRCS(
    events.h
    gateway.h
    session_updater.h
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/resource_pools
    ydb/core/scheme
    ydb/library/aclib
    ydb/library/actors/core
    ydb/public/api/protos
    ydb/services/workload_manager/classifiers
    yql/essentials/core/issue
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    actors
    classifiers
    common
    metadata_subscription
    registry
    service
    state
    tables
)

RECURSE_FOR_TESTS(
    ut
)
