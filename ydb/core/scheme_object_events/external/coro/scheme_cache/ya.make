LIBRARY()

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_object_events/external/coro
    ydb/core/scheme_object_events/models
    ydb/core/tx/scheme_cache
    ydb/library/actors/core
)

SRCS(
    actions.h
    runner.cpp
)

END()
