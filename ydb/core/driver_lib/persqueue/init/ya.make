LIBRARY()

SRCS(
    initializers.h
    persqueue.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/mind
    ydb/core/persqueue
    ydb/core/persqueue/common/proxy
    ydb/core/persqueue/deferred_publish
    ydb/core/persqueue/pqtablet/cache
    ydb/core/persqueue/public/cluster_tracker
    ydb/core/persqueue/public/write_sessions_quoter
    ydb/core/protos
    ydb/core/tablet
    ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
