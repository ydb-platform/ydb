LIBRARY()

SRCS(schema.cpp)

PEERDIR(
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tx/scheme_cache
    ydb/library/ydb_issue
    ydb/public/api/protos
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
