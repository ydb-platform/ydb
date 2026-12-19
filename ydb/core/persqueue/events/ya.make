YQL_LIBRARY()

SRCS(
    global.cpp
    internal.cpp
    serialization_diagnostics.cpp
)

PEERDIR(
    ydb/library/actors/core
    ydb/core/base
    ydb/core/keyvalue
    ydb/core/protos
    ydb/core/persqueue/pqtablet/blob
    ydb/core/persqueue/public/counters
    ydb/core/tablet
    ydb/public/api/grpc/draft
    ydb/public/api/protos
    ydb/library/persqueue/topic_parser
    ydb/core/persqueue/events/internal/protos
)

END()

RECURSE(
    internal/protos
)

RECURSE_FOR_TESTS(
    ut
)
