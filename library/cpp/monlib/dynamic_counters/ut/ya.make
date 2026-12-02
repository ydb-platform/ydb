UNITTEST_FOR(library/cpp/monlib/dynamic_counters)


SRCS(
    contention_ut.cpp
    counters_ut.cpp
    encode_ut.cpp
)

PEERDIR(
    library/cpp/http/simple
    library/cpp/monlib/consumers
    library/cpp/monlib/encode/protobuf
    library/cpp/monlib/encode/json
)

END()
