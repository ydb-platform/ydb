LIBRARY()

PEERDIR(
    ydb/core/scheme_object_events/models
    ydb/library/actors/core
)

SRCS(
    coro_context.cpp
    coro_context.h
    retry_policy.cpp
    retry_policy.h
)

END()

RECURSE(
    scheme_cache
    schemeshard
)
