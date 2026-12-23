LIBRARY()

SRCS(
    sizing.cpp
)

PEERDIR(
    ydb/library/conclusion
)

END()

RECURSE_FOR_TESTS(
    ut
)
