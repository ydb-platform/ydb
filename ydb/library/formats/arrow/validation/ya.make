LIBRARY(library-formats-arrow-validation)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/library/actors/core
    ydb/library/conclusion/verify
)

SRCS(
    validation.cpp
)

END()
