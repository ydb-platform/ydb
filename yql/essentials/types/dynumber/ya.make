LIBRARY()

SRCS(
    cast.h
    dynumber.cpp
    cast.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
