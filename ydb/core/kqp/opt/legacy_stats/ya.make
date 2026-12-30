YQL_LIBRARY()

SRCS(
    kqp_stats_inference.cpp
    kqp_stats_store.cpp
)

PEERDIR(
    ydb/core/kqp/opt/cbo
    ydb/core/kqp/opt/cbo/solver
    ydb/library/yql/dq/expr_nodes
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/expr_nodes
    yql/essentials/core/expr_nodes_gen
)

END()

RECURSE_FOR_TESTS(ut)
