LIBRARY()

SRCS(
    base.cpp
    path_aliasing.cpp
    base_service.h
    base.h
    request_paths.h
    http_database_access_verdict.h
)

PEERDIR(
    library/cpp/containers/stack_vector
    ydb/core/audit
    ydb/core/path_aliasing
    ydb/library/grpc/server
    ydb/library/ydb_issue/proto
    ydb/library/yql/public/ydb_issue
    library/cpp/string_utils/quote
    ydb/core/base
    ydb/core/grpc_services/counters
    ydb/core/grpc_streaming
    ydb/core/jaeger_tracing
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/resources
    yql/essentials/public/issue
    yql/essentials/public/issue/protos
)

GENERATE_ENUM_SERIALIZATION(http_database_access_verdict.h)

END()

RECURSE_FOR_TESTS(
    ut
)
