UNITTEST_FOR(ydb/services/workload_manager/state)

FORK_SUBTESTS()

SIZE(MEDIUM)

SRCS(
    gateway_ut.cpp
    resource_pool_tracker_ut.cpp
    workload_manager_state_actor_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/cms/console
    ydb/core/kqp/common/simple
    ydb/core/kqp/runtime/scheduler
    ydb/core/protos
    ydb/core/testlib/basics
    ydb/services/metadata
    ydb/services/metadata/abstract
    ydb/services/metadata/ds_table
    ydb/services/workload_manager
    ydb/services/workload_manager/common
    ydb/services/workload_manager/metadata_subscription/resource_pool_classifier
    ydb/services/workload_manager/service
    ydb/services/workload_manager/ut/common
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
