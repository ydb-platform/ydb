LIBRARY()

PEERDIR(
    ydb/core/base
    ydb/core/persqueue/writer
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_object_events/events
    ydb/core/scheme_object_events/models
    ydb/core/tx/scheme_cache
    ydb/library/actors/core
    ydb/library/services
)

SRCS(
    sender.cpp
    sender.h
)

END()
