RECURSE(
    filterable
)

YQL_LIBRARY()

PEERDIR(
    ydb/library/conclusion/verify
    contrib/libs/apache/arrow
    ydb/library/accessor
    ydb/library/actors/core
    ydb/library/conclusion
    ydb/library/formats/arrow
)

SRCS(
    container.cpp
)

END()
