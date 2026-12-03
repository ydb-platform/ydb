UNITTEST()

ENV(YDB_FEATURE_FLAGS="enable_topic_transfer,enable_topic_autopartitioning_for_cdc,enable_topic_autopartitioning_for_replication,enable_cdc_key_range_partitioning,enable_async_replication_schema_changes")

SRCS(
    key_range_schema.cpp
)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/functional/replication/ut_key_range_helpers/test_common.inc)

END()
