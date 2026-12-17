UNITTEST_FOR(ydb/core/kqp/proxy_service)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:4)
ELSE()
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    kqp_kill_session_proxy_ut.cpp
    kqp_proxy_ut.cpp
    kqp_script_executions_ut.cpp
)

PEERDIR(
    library/cpp/protobuf/interop
    library/cpp/protobuf/json
    ydb/core/cms/console
    ydb/core/fq/libs/checkpoint_storage/events
    ydb/core/kqp/proxy_service
    ydb/core/kqp/run_script_actor
    ydb/core/kqp/ut/common
    ydb/library/testlib/common
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/providers/common/http_gateway/ut_helpers
    ydb/public/lib/ut_helpers
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/query
    ydb/services/workload_manager/ut/common
    ydb/services/ydb
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
