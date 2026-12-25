LIBRARY()

SRCS(
    mlp_changer.cpp
    mlp_describer.cpp
    mlp_purger.cpp
    mlp_reader.cpp
    mlp_writer.cpp
    mlp.cpp
    topic_identity.cpp
)

PEERDIR(
    ydb/core/persqueue/events
    ydb/core/persqueue/public
    ydb/core/persqueue/public/describer
    ydb/public/sdk/cpp/src/library/kafka
)

END()

RECURSE_FOR_TESTS(
    ut
)
