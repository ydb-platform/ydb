UNITTEST()

SIZE(SMALL)

SRCS(
    holder_ut.cpp
    utils_ut.cpp
)

PEERDIR(
    ydb/services/sqs_topic/queue_url
    ydb/services/sqs_topic/queue_url/holder
)

END()
