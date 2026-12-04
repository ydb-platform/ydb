LIBRARY()

SRCS(
    fdw_template.cpp
)

PEERDIR(
    ydb/core/kqp/common/simple
    yql/essentials/public/issue
    yql/essentials/sql/v1/lexer
    yql/essentials/sql/v1/lexer/antlr4
)

END()

RECURSE_FOR_TESTS(
    ut
)
