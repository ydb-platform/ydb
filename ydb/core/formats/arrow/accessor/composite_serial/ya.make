YQL_LIBRARY()

PEERDIR(
    ydb/library/conclusion/verify
    contrib/libs/apache/arrow
    ydb/core/formats/arrow/accessor/abstract
    ydb/core/formats/arrow/common
    ydb/core/formats/arrow/save_load
)

SRCS(
    accessor.cpp
)

END()
