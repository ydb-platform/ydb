LIBRARY()

SRCS(
    kqp_check_script_lease_actor.cpp
    kqp_finalize_script_actor.cpp
    kqp_finalize_script_service.cpp
)

PEERDIR(
    ydb/core/fq/libs/checkpoint_storage/events
    ydb/core/kqp/counters
    ydb/core/kqp/federated_query/actors
    ydb/core/kqp/script_executions/common
    ydb/core/kqp/script_executions/table_queries
    ydb/core/mind
    ydb/core/tx/scheme_cache
    ydb/library/table_creator
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/providers/s3/actors_factory
)

YQL_LAST_ABI_VERSION()

END()
