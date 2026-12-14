YQL_LIBRARY()

SRCS(
    column_expressions.cpp
    result.cpp
    events.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/lwtrace
    ydb/core/kqp/common/compilation/protos
    ydb/core/kqp/common/simple
    ydb/core/protos
    ydb/core/util
    ydb/library/aclib
    ydb/library/actors/core
    yql/essentials/ast
    yql/essentials/public/issue
)

END()

RECURSE(protos)

RECURSE_FOR_TESTS(ut)
