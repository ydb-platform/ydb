YQL_LIBRARY()

SRCS(
    column_expressions.cpp
    result.cpp
    events.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/lwtrace
    ydb/core/kqp/common/compile_cache
    ydb/core/kqp/common/simple
    ydb/core/protos
    ydb/core/scheme/protos
    ydb/core/util
    ydb/library/aclib
    ydb/library/actors/core
    ydb/public/api/protos
    yql/essentials/ast
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
