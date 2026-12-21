LIBRARY()

SRCS(
    column_mapping.cpp
)

END()

RECURSE_FOR_TESTS(
    fuzz
    ut
)
