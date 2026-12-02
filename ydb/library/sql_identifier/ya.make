YQL_LIBRARY()

SRCS(
    sql_identifier.cpp
)

PEERDIR(
    yql/essentials/ast
)

END()

RECURSE_FOR_TESTS(
    ut
)
