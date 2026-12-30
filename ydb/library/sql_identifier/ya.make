YQL_LIBRARY()

SRCS(
    ansi_quoted.cpp
    sql_identifier.cpp
    yql_string_literal.cpp
)

PEERDIR(
    yql/essentials/ast
)

END()

RECURSE_FOR_TESTS(
    ut
)
