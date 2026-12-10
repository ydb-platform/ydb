YQL_LIBRARY()

SRCS(
    actors_factory.cpp
    coordinator.cpp
    leader_election.cpp
    local_leader_election.cpp
    probes.cpp
    row_dispatcher.cpp
    row_dispatcher_service.cpp
    topic_session.cpp
)

PEERDIR(
    ydb/library/yql/providers/common/message_stream/async_io
    ydb/core/kqp/runtime/scheduler
    ydb/services/workload_manager
    ydb/core/fq/libs/config/protos
    ydb/core/fq/libs/metrics
    ydb/core/fq/libs/row_dispatcher/common
    ydb/core/fq/libs/row_dispatcher/events
    ydb/core/fq/libs/row_dispatcher/format_handler
    ydb/core/fq/libs/row_dispatcher/memory
    ydb/core/fq/libs/row_dispatcher/purecalc_compilation
    ydb/core/fq/libs/shared_resources
    ydb/core/fq/libs/ydb

    ydb/core/mon
    ydb/core/mind

    ydb/library/actors/core
    ydb/library/security
    ydb/library/yql/dq/actors
    ydb/library/yql/dq/actors/common
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/proto
    ydb/library/yql/providers/pq/common
    ydb/library/yql/providers/pq/gateway/abstract
    ydb/library/yql/providers/pq/gateway/clients/message_stream
    ydb/library/yql/providers/pq/provider

    ydb/public/sdk/cpp/adapters/issue
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
)

END()

RECURSE(
    common
    events
    format_handler
    memory
    purecalc_compilation
    purecalc_no_pg_wrapper
)

IF(NOT EXPORT_CMAKE)
    RECURSE_FOR_TESTS(
        ut
    )
ENDIF()
