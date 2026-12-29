LIBRARY()

SRCS(
    event_helpers.cpp
    tracing_support.cpp
)



PEERDIR(
    ydb/core/base
    ydb/core/persqueue/common
    ydb/library/logger
)

END()

RECURSE_FOR_TESTS(
)
