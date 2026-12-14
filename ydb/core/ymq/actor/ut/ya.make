UNITTEST()

PEERDIR(
    contrib/libs/yaml-cpp
    ydb/core/mind/address_classification
    ydb/core/testlib/audit_helpers
    ydb/core/protos
    ydb/core/testlib/default
    ydb/core/ymq/actor
    ydb/core/ymq/base
    ydb/core/ymq/http
)

SRCS(
    infly_ut.cpp
    message_delay_stats_ut.cpp
    message_group_id_ut.cpp
    sha256_ut.cpp
    metering_ut.cpp
    source_address_ut.cpp
    topic_sqs_action_metrics_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
