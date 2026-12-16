LIBRARY()

SRCS(
    columnshard.cpp
    initializers.h
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/mind
    ydb/core/protos
    ydb/core/tablet
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/column_fetching
    ydb/core/tx/columnshard/data_accessor/cache_policy
    ydb/core/tx/columnshard/flow_control_manager
    ydb/core/tx/columnshard/overload_manager
    ydb/core/tx/conveyor_composite/common/config
    ydb/core/tx/conveyor_composite/service
    ydb/core/tx/conveyor_composite/usage
    ydb/core/tx/general_cache/service
    ydb/core/tx/general_cache/usage
    ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
