UNITTEST_FOR(ydb/services/workload_manager/registry)

FORK_SUBTESTS()

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:4)
ELSE()
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    databases_tracker_ut.cpp
    pools_tracker_ut.cpp
    resource_pool_registry_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/base
    ydb/core/cms/console/events
    ydb/core/grpc_services/local_rpc
    ydb/core/kqp/common/simple
    ydb/core/kqp/runtime/scheduler
    ydb/core/kqp/ut/common
    ydb/core/testlib/actors
    ydb/core/testlib/basics
    ydb/core/tx/scheme_board
    ydb/public/api/grpc
    ydb/services/workload_manager/actors
    ydb/services/workload_manager/ut/common
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
