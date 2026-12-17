LIBRARY()

PEERDIR(
    ydb/core/base
    ydb/core/scheme_object_events/models
    ydb/core/scheme_object_events/models/proto
    ydb/library/actors/core
)

SRCS(
    events.cpp
    events.h
)

END()
