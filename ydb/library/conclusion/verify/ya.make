LIBRARY()

SRCS(
    verify.cpp
)

PEERDIR(
    ydb/library/actors/core
    ydb/library/actors/struct_log
    ydb/library/conclusion
    ydb/library/services
)

END()

RECURSE_FOR_TESTS(
    ut
)
