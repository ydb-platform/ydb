LIBRARY()

SRCS(
    kqp_column_expression_validation.cpp
    kqp_compile_actor.cpp
    kqp_compile_service.cpp
    kqp_generic_plan_build.cpp
    kqp_generic_plan_lookup.cpp
    kqp_query_cache.cpp
    kqp_compile_computation_pattern_service.cpp
    kqp_warmup_compile_actor.cpp
)

PEERDIR(
    library/cpp/protobuf/json
    ydb/core/actorlib_impl
    ydb/core/base
    ydb/core/cms/console/events
    ydb/core/kqp/common
    ydb/core/kqp/common/compile_cache
    ydb/core/kqp/common/simple
    ydb/core/kqp/common/warmup
    ydb/core/kqp/compile_service/helpers
    ydb/core/kqp/counters
    ydb/core/kqp/opt/rbo/html_log/monitor
    ydb/core/kqp/federated_query
    ydb/core/kqp/host
    ydb/core/kqp/opt
    ydb/core/kqp/opt/rbo
    ydb/core/kqp/provider
    ydb/core/kqp/provider/generated_columns
    ydb/core/kqp/sql
    ydb/core/kqp/tracing
    ydb/core/mind
    ydb/core/path_aliasing
    ydb/core/scheme
    ydb/core/tx/scheme_cache
    ydb/core/ydb_convert
    ydb/library/actors/interconnect
    ydb/library/query_actor
    ydb/library/security
    ydb/library/ydb_issue
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    helpers
    obfuscate
)

RECURSE_FOR_TESTS(
    obfuscate/ut
    ut
)
