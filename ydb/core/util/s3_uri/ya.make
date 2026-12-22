LIBRARY()

SRCS(
    s3_uri.cpp
)

PEERDIR(
    library/cpp/uri
    ydb/core/protos
    ydb/library/accessor
    ydb/library/conclusion
)

END()

RECURSE_FOR_TESTS(
    ut
)
