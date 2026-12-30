YQL_LIBRARY()

SRCS(
    cpu_load_actors.cpp
    pool_handlers_actors.cpp
    scheme_actors.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/kqp/common/events
    ydb/core/kqp/common/simple
    ydb/core/protos
    ydb/core/protos/schemeshard
    ydb/core/resource_pools
    ydb/core/tx/schemeshard
    ydb/core/tx/tx_proxy
    ydb/library/aclib
    ydb/library/actors/core
    ydb/library/query_actor
    ydb/library/table_creator
    ydb/services/workload_manager/common
    ydb/services/workload_manager/tables
)

END()
