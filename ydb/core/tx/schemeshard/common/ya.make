LIBRARY()

SRCS(
    validation.cpp
)

PEERDIR(
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_types
)

END()

RECURSE_FOR_TESTS(ut)
