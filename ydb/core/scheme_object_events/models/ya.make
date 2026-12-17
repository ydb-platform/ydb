LIBRARY()

PEERDIR(
    ydb/core/scheme_object_events/models/proto
)

SRCS(
    result.cpp
    result.h
    traits.h
)

END()

RECURSE(
    proto
)
