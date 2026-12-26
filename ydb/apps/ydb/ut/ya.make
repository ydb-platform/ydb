UNITTEST()

REQUIREMENTS(ram:32)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

DEPENDS(
    ydb/apps/ydb
)

ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(YDB_FEATURE_FLAGS="enable_topic_service_tx,enable_relative_paths")

SRCS(
    export.cpp
    import.cpp
    mock_env.cpp
    operation.cpp
    read_table.cpp
    run_ydb.cpp
    sql_resource_pool.cpp
    supported_codecs.cpp
    supported_codecs_fixture.cpp
    relative_paths.cpp
    topic_reset_offset.cpp
    workload-testshard.cpp
    workload-topic.cpp
    workload-transfer-topic-to-table.cpp
    ydb-dump.cpp
)

PEERDIR(
    contrib/libs/grpc
    contrib/libs/fmt
    contrib/libs/jwt-cpp
    library/cpp/json
    library/cpp/json/writer
    library/cpp/regex/pcre
    ydb/core/security/certificate_check/test_utils
    ydb/core/wrappers/ut_helpers
    ydb/public/api/client/yc_public/iam
    ydb/public/lib/ydb_cli/dump
    ydb/public/sdk/cpp/src/client/coordination
    ydb/public/sdk/cpp/src/client/rate_limiter
    ydb/public/sdk/cpp/src/client/topic
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/tests/unit/client/oauth2_token_exchange/helpers
    ydb/public/lib/ydb_cli/commands/topic_workload
)

INCLUDE(${ARCADIA_ROOT}/ydb/public/tools/ydb_recipe/recipe.inc)

END()

RECURSE(
    auth
)
