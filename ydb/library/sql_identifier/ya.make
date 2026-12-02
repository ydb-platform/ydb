LIBRARY()

SRCS(
    sql_identifier.cpp
)

END()

RECURSE(
    yql
)

RECURSE_FOR_TESTS(
    ut
)
