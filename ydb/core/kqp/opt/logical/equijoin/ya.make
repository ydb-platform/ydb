YQL_LIBRARY()

SRCS(
    kqp_opt_equi_join_cbo.cpp
    kqp_opt_join.cpp
)

PEERDIR(
    ydb/core/kqp/opt/cbo
    ydb/core/kqp/opt/cbo/solver
    ydb/core/kqp/opt/legacy_stats
    ydb/library/yql/dq/common
    ydb/library/yql/dq/expr_nodes
    ydb/library/yql/dq/opt/core
    yql/essentials/core
    yql/essentials/core/expr_nodes_gen
)

END()

RECURSE_FOR_TESTS(ut)
