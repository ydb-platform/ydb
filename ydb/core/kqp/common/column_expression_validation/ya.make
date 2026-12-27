YQL_LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/discovery
    ydb/core/kqp/common/compilation
    ydb/core/kqp/common/simple
    ydb/core/protos
    ydb/library/actors/core
    ydb/library/yql/public/ydb_issue
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
