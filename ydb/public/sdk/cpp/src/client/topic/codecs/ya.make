LIBRARY()

SRCS(
    GLOBAL codecs.cpp
    kafka_batch_compression.h
)

PEERDIR(
    ydb/public/sdk/cpp/src/library/kafka
    ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic
)

END()
