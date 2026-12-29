UNITTEST_FOR(ydb/public/sdk/cpp/src/client/topic)

INCLUDE(${ARCADIA_ROOT}/ydb/public/sdk/cpp/tests/coverage.inc)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(16)
ENDIF()

PEERDIR(
    contrib/libs/opentelemetry-cpp
    ydb/public/sdk/cpp/plugins/metrics/otel
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
)

YQL_LAST_ABI_VERSION()

ENV(PQ_EXPERIMENTAL_DIRECT_READ="1")

SRCDIR(
    ydb/public/sdk/cpp/src/client/topic/ut
    ydb/public/sdk/cpp/src/client/topic
)

SRCS(
    basic_usage_ut.cpp
    describe_topic_ut.cpp
    direct_read_ut.cpp
    local_partition_ut.cpp
    reader_buffer_metrics_integration_ut.cpp
    reader_buffer_metrics_ut.cpp
    reader_metrics_ut.cpp
    topic_to_table_ut.cpp
)

RESOURCE(
    ydb/public/sdk/cpp/src/client/topic/ut/resources/topic_A_partition_0_v24-4-2.dat topic_A_partition_0_v24-4-2.dat
    ydb/public/sdk/cpp/src/client/topic/ut/resources/topic_A_partition_1_v24-4-2.dat topic_A_partition_1_v24-4-2.dat
)

END()
