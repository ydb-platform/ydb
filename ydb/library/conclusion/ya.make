LIBRARY()

SRCS(
    result.cpp
    status.cpp
)

PEERDIR(
    util
    ydb/library/conclusion/generic
)

END()

RECURSE(
    verify
)
