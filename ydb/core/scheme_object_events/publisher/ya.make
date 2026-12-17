LIBRARY()

PEERDIR(
    ydb/core/protos
    ydb/core/protos/schemeshard
    ydb/core/scheme
    ydb/core/scheme_object_events/events
    ydb/core/scheme_object_events/external/coro
    ydb/core/scheme_object_events/external/coro/scheme_cache
    ydb/core/scheme_object_events/external/coro/schemeshard
    ydb/core/scheme_object_events/models
    ydb/core/scheme_object_events/models/proto
    ydb/library/actors/core
)

SRCS(
    build_coro.cpp
    build_coro.h
    builder.h
    builders/login_builder.cpp
    builders/login_builder.h
    builders/move_table_builder.cpp
    builders/move_table_builder.h
    builders/resource_pool_builder.cpp
    builders/resource_pool_builder.h
    classification.cpp
    classification.h
    dispatcher.cpp
    dispatcher.h
    tx_completion.h
)

END()
