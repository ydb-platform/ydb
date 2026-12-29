YQL_LIBRARY()

SRCS(
    async_context.h
    result.h
    retry_policy.cpp
    retry_policy.h
    scheme_cache/actions.h
    scheme_cache/runner.cpp
    schemeshard/actions.h
    schemeshard/runner.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/library/actors/async
    ydb/library/actors/core
)

END()
