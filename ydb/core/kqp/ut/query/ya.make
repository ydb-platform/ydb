UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(50)

REQUIREMENTS(cpu:1)
SIZE(MEDIUM)

SRCS(
    kqp_analyze_ut.cpp
    kqp_explain_ut.cpp
    kqp_limits_ut.cpp
    kqp_params_ut.cpp
    kqp_path_aliases_ut.cpp
    kqp_prepared_query_properties_ut.cpp
    kqp_query_ut.cpp
    kqp_query_event_log_ut.cpp
    kqp_relative_path_prefix_ut.cpp
    kqp_stats_ut.cpp
    kqp_types_ut.cpp
    kqp_write_affinity_ut.cpp
)

PEERDIR(
    ydb/core/kqp/common/simple
    ydb/core/statistics/ut_common
    ydb/library/yql/udfs/statistics_internal
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/operation
    ydb/public/lib/scheme_types
    ydb/core/kqp
    ydb/core/kqp/ut/common
    yql/essentials/sql/pg_dummy
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/hyperloglog
)

YQL_LAST_ABI_VERSION()

END()
