YQL_LIBRARY()

SRCS(
    clients/scheme_cache.cpp
    clients/schemeshard.cpp
    clients/tablet_call.cpp
    controls.cpp
    dispatcher.cpp
    events_buffer.cpp
    handlers/alter_resource_pool.cpp
    handlers/create_resource_pool.cpp
    handlers/drop_resource_pool.cpp
    handlers/ignore.cpp
    handlers/not_supported.cpp
    handlers/unknown_operation.cpp
    readers/dropped_path.cpp
    readers/resource_pool.cpp
    replication_source/replication_source.cpp
    replication_source/topic_writer.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/control/lib
    ydb/core/persqueue/writer
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet
    ydb/core/tx/replication/scheme_events/proto
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/core/util
    ydb/library/actors/async
    ydb/library/actors/core
    ydb/library/services
    ydb/public/api/protos
)

END()

RECURSE(
    proto
)

RECURSE_FOR_TESTS(
    ut
    ut_event_delivery
)
