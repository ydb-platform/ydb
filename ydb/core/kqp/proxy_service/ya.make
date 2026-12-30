LIBRARY()

SRCS(
    kqp_proxy_databases_cache.cpp
    kqp_proxy_peer_stats_calculator.cpp
    kqp_proxy_service.cpp
    kqp_query_text_cache_service.cpp
    kqp_session_info.cpp
)

PEERDIR(
    library/cpp/cache
    library/cpp/string_utils/quote
    ydb/core/actorlib_impl
    ydb/core/base
    ydb/core/cms/console/events
    ydb/core/fq/libs/row_dispatcher
    ydb/core/kqp/common
    ydb/core/kqp/common/events
    ydb/core/kqp/common/simple
    ydb/core/kqp/common/warmup
    ydb/core/kqp/compile_service
    ydb/core/kqp/counters
    ydb/core/kqp/federated_query/actors/pq_checkpoint_provider_integration
    ydb/core/kqp/federated_query/streaming
    ydb/core/kqp/gateway/behaviour/streaming_query
    ydb/core/kqp/runtime/scheduler
    ydb/core/kqp/runtime/scheduler/service
    ydb/core/kqp/script_executions/finalization
    ydb/core/kqp/script_executions/table_queries
    ydb/core/kqp/tracing
    ydb/core/mon
    ydb/core/protos
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/library/actors/core
    ydb/library/actors/http
    ydb/library/security
    ydb/library/yql/dq/actors/common
    ydb/library/yql/dq/actors/spilling
    ydb/library/yql/providers/common/http_gateway
    ydb/library/yql/providers/s3/actors_factory
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/library/operation_id/protos
    ydb/services/workload_manager
    ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
