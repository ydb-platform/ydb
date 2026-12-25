UNITTEST_FOR(ydb/core/kqp/script_executions/table_queries)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:4)
ELSE()
    REQUIREMENTS(cpu:1)
ENDIF()

SRCS(
    kqp_script_executions_ut.cpp
)

PEERDIR(
    library/cpp/protobuf/interop
    library/cpp/protobuf/json
    ydb/core/cms/console/events
    ydb/core/fq/libs/checkpoint_storage/events
    ydb/core/kqp/script_executions/common
    ydb/core/kqp/script_executions/finalization
    ydb/core/kqp/script_executions/table_queries
    ydb/core/kqp/ut/common
    ydb/library/testlib/common
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/providers/common/http_gateway/ut_helpers
    ydb/public/lib/ut_helpers
    ydb/public/sdk/cpp/src/client/driver
    ydb/services/ydb
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
