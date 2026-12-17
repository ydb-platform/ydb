LIBRARY()

PEERDIR(
    ydb/core/scheme_object_events/external/coro
    ydb/core/scheme_object_events/models
)

SRCS(
    fake_coro_context.cpp
    fake_coro_context.h
)

END()
