UNITTEST_FOR(ydb/public/sdk/cpp/src/client/persqueue_public)

SRCS(
    replication_attributes_ut.cpp
    topic_id_ut.cpp
    write_mode_ut.cpp
)

PEERDIR(
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/persqueue_public/impl
)

END()
