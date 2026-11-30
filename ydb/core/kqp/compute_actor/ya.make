LIBRARY()

SRCS(
    kqp_anonymous_compute_actor.cpp
    kqp_compute_actor.cpp
    kqp_compute_actor_factory.cpp
    kqp_compute_actor_helpers.cpp
    kqp_compute_events.cpp
    kqp_compute_state.cpp
    kqp_compute_task_queue.cpp
    kqp_pure_compute_actor.cpp
    kqp_queued_compute_actor.cpp
    kqp_scan_common.cpp
    kqp_scan_compute_actor.cpp
    kqp_scan_compute_manager.cpp
    kqp_scan_compute_stat.cpp
    kqp_scan_events.cpp
    kqp_scan_fetcher_actor.cpp
    kqp_schedulable_compute_actor.h
)

PEERDIR(
    ydb/core/actorlib_impl
    ydb/core/base
    ydb/core/kqp/common/events
    ydb/core/kqp/federated_query
    ydb/core/kqp/federated_query/actors/lookup_actor
    ydb/core/kqp/runtime
    ydb/core/kqp/runtime/scheduler
    ydb/core/kqp/tracing
    ydb/core/sys_view/scan_factory
    ydb/core/tx/datashard
    ydb/core/tx/scheme_cache
    ydb/library/formats/arrow
    ydb/library/formats/arrow/common
    ydb/library/formats/arrow/protos
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/actors/input_transforms
    ydb/library/yql/dq/comp_nodes
    ydb/library/yql/providers/generic/actors
    ydb/library/yql/providers/pq/async_io
    ydb/library/yql/providers/s3/actors_factory
    ydb/library/yql/providers/solomon/actors
    ydb/library/yql/providers/ydb_external/actors
    ydb/library/yql/providers/yt/async_io
    ydb/services/udf_store/wasm
    yql/essentials/public/issue
)

GENERATE_ENUM_SERIALIZATION(kqp_compute_state.h)
YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
