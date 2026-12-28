UNITTEST()

PEERDIR(
    contrib/libs/yaml-cpp
    ydb/core/mind/address_classification
    ydb/core/testlib/audit_helpers
    ydb/core/testlib/basics
    ydb/core/testlib/default
    ydb/core/ymq/actor
    ydb/core/ymq/base
    ydb/core/ymq/http
)

SRCS(
    configuration_ut.cpp
    create_topic_tx_ut.cpp
    sha256_ut.cpp
    metering_ut.cpp
    queue_quoter_ut.cpp
    source_address_ut.cpp
    topic_created_before_configuration_ut.cpp
    topic_sqs_action_metrics_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
