LIBRARY()

SRCS(
    encoder.cpp
    encoder_state.cpp
    format.cpp
    process_start_time.cpp
    varint.cpp
)

PEERDIR(
    library/cpp/http/io
    library/cpp/monlib/metrics
)

GENERATE_ENUM_SERIALIZATION_WITH_HEADER(encoder_state_enum.h)

END()

RECURSE(
    fuzz
    ut
)
