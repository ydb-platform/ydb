GTEST()

SRCS(
    distributed_write_ut.cpp
    raw_batch_request_ut.cpp
    raw_requests_ut.cpp
)

PEERDIR(
    yt/cpp/mapreduce/http_client
    yt/cpp/mapreduce/tests/native/test_helpers
    library/cpp/testing/common
)

END()
