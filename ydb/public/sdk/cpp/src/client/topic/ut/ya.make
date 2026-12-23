UNITTEST_FOR(ydb/public/sdk/cpp/src/client/topic)

INCLUDE(${ARCADIA_ROOT}/ydb/public/sdk/cpp/tests/coverage.inc)

REQUIREMENTS(ram:32 cpu:1)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    REQUIREMENTS(cpu:4)
ELSE()
    SIZE(MEDIUM)
ENDIF()

FORK_SUBTESTS()

PEERDIR(
    contrib/libs/opentelemetry-cpp
    library/cpp/testing/common
    ydb/library/persqueue
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/public/sdk/cpp/adapters/executor
    ydb/public/sdk/cpp/plugins/metrics/otel
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
    ydb/public/sdk/cpp/src/library/kafka
)

YQL_LAST_ABI_VERSION()

SRCS(
    basic_usage_ut.cpp
    content_based_deduplication_ut.cpp
    describe_topic_ut.cpp
    deferred_publication_ack_state_ut.cpp
    local_partition_ut.cpp
    producer_deferred_publication_ut.cpp
    producer_retry_policy_ut.cpp
    read_session_accounting_ut.cpp
    read_session_credentials_ut.cpp
    read_session_event_ut.cpp
    read_session_kafka_timestamps_ut.cpp
    reader_buffer_metrics_integration_ut.cpp
    reader_buffer_metrics_ut.cpp
    reader_metrics_integration_ut.cpp
    reader_metrics_ut.cpp
    reset_offset_ut.cpp
    topic_deferred_publish_ut.cpp
    topic_metrics_integration_ut.cpp
    topic_path_ut.cpp
    topic_to_table_ut.cpp
    topic_tx_skip_conflict_ut.cpp
    write_session_connect_ut.cpp
    write_session_flush_ut.cpp
    write_session_size_ut.cpp
    writer_metrics_ut.cpp
)

RESOURCE(
    ydb/public/sdk/cpp/src/client/topic/ut/resources/topic_A_partition_0_v24-4-2.dat topic_A_partition_0_v24-4-2.dat
    ydb/public/sdk/cpp/src/client/topic/ut/resources/topic_A_partition_1_v24-4-2.dat topic_A_partition_1_v24-4-2.dat
)

END()

RECURSE_FOR_TESTS(
    replication
    with_direct_read_ut
    slow
)
