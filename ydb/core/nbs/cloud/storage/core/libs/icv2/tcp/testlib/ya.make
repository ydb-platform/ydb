LIBRARY()

SRCS(
    socket_test.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    library/cpp/testing/unittest
)

END()
