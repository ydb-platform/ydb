UNITTEST_FOR(ydb/core/kqp/executer_actor)

SIZE(MEDIUM)
REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:4)
ENDIF()
FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(26)
ELSE()
    SPLIT_FACTOR(8)
ENDIF()

SRCS(
    kqp_compute_actor_creation_ut.cpp
    kqp_executer_stats_ut.cpp
    kqp_executer_ut.cpp
    kqp_planner_ut.cpp
    kqp_tasks_graph_ut.cpp
    max_tasks_graph_ut.cpp
)

PEERDIR(
    ydb/core/kqp/common
    ydb/core/kqp/runtime/scheduler
    ydb/core/kqp/ut/common
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
