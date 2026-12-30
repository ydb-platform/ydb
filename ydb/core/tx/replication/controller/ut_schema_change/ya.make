UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(12)
ENDIF()

SIZE(MEDIUM)

TIMEOUT(600)

PEERDIR(
    ydb/core/tx/replication/controller/protos
    ydb/core/tx/replication/service
    ydb/core/tx/replication/ut_helpers
    ydb/core/wrappers/ut_helpers
    ydb/library/aws_init
    ydb/library/yql/udfs/digest
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/export
    ydb/public/sdk/cpp/src/client/import
    ydb/public/sdk/cpp/src/client/operation
    library/cpp/testing/unittest
    yql/essentials/udfs/common/digest
)

SRCS(
    bootstrap_ut.cpp
    checksum_ut.cpp
    dst_delivery_retry_ut.cpp
    schema_change_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
