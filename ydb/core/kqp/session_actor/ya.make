LIBRARY()

SRCS(
    kqp_log_query.cpp
    kqp_query_state.cpp
    kqp_query_stats.cpp
    kqp_response.cpp
    kqp_session_actor.cpp
    kqp_snapshot_tables.cpp
    kqp_temp_tables_manager.cpp
    kqp_worker_actor.cpp
    kqp_worker_common.cpp
)

PEERDIR(
    ydb/core/docapi
    ydb/core/engine
    ydb/core/kqp/common
    ydb/core/kqp/common/simple
    ydb/core/kqp/compile_service
    ydb/core/kqp/federated_query
    ydb/core/kqp/gateway
    ydb/core/kqp/opt
    ydb/core/kqp/tracing
    ydb/core/path_aliasing
    ydb/core/tx/schemeshard
    ydb/library/security
    ydb/library/yql/dq/actors/protos
    ydb/public/sdk/cpp/src/library/operation_id
    ydb/services/workload_manager/service
)

YQL_LAST_ABI_VERSION()

END()
