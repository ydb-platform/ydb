LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)


SRCS(
    parse_avro_schema.cpp
    serialize.cpp
    schema_match.cpp
)

PEERDIR(
    yt/yt/core
    library/cpp/skiff
)

END()

RECURSE_FOR_TESTS(
    unittests
)
