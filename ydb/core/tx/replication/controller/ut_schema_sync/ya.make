UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()

TIMEOUT(600)

PEERDIR(
    ydb/core/tablet_flat/test/libs/table
    ydb/core/tx/replication/service
    ydb/core/tx/replication/ut_helpers
    ydb/core/wrappers/ut_helpers
    ydb/library/aws_init
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/export
    ydb/public/sdk/cpp/src/client/import
    ydb/public/sdk/cpp/src/client/operation
    library/cpp/testing/unittest
)

SRCS(
    schema_sync_drop_ut.cpp
    schema_sync_import_ut.cpp
    schema_sync_late_join_ut.cpp
    schema_sync_rounds_ut.cpp
    schema_sync_sensors_ut.cpp
    schema_sync_states_ut.cpp
    schema_sync_topic_ut.cpp
    schema_sync_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
