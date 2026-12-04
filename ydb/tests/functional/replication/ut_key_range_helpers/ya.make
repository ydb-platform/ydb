LIBRARY()

PEERDIR(
    library/cpp/testing/unittest
    library/cpp/threading/local_executor
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
)

SRCS(
    helpers.cpp
)

END()
