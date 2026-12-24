GTEST(unittester-core-yson)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

PROTO_NAMESPACE(yt)

SRCS(
    buffered_binary_yson_writer_ut.cpp
    buffered_yson_writer_ut.cpp
    depth_limiting_yson_consumer_ut.cpp
    filter_ut.cpp
    lexer_ut.cpp
    list_verb_lazy_yson_consumer_ut.cpp
    protobuf_scalar_type_ut.cpp
    protobuf_yson_schema_ut.cpp
    protobuf_yson_ut.cpp
    ypath_designated_yson_consumer_ut.cpp
    ypath_filtering_yson_consumer_ut.cpp
    yson_builder_ut.cpp
    yson_parser_ut.cpp
    yson_pull_parser_ut.cpp
    yson_token_writer_ut.cpp
    yson_ut.cpp
    yson_writer_ut.cpp

    proto/protobuf_scalar_type_ut.proto
    proto/protobuf_yson_ut.proto
    proto/protobuf_yson_casing_ut.proto
    proto/protobuf_yson_casing_ext_ut.proto
    proto/protobuf_yson_schema_ut.proto
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/core
    yt/yt/core/test_framework
)

REQUIREMENTS(
    cpu:4
    ram:4
    ram_disk:1
)

FORK_TESTS()

SPLIT_FACTOR(5)

SIZE(SMALL)

IF (OS_DARWIN)
    SIZE(LARGE)
    TAG(
        ya:fat
        ya:force_sandbox
        ya:exotic_platform
        ya:large_tests_on_single_slots
    )
ENDIF()

ENV(ASAN_OPTIONS="detect_leaks=0")

END()
