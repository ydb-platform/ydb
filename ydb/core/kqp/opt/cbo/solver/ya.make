YQL_LIBRARY()

PEERDIR(
    library/cpp/containers/stack_vector
    ydb/core/kqp/opt/cbo
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/expr_nodes
    yql/essentials/core/expr_nodes_gen
    yql/essentials/public/decimal
)

SRCS(
    kqp_opt_cbo_latency_predictor.cpp
    kqp_opt_conflict_rules_collector.cpp
    kqp_opt_constant_expr.cpp
    kqp_opt_join_cbo_factory.cpp
    kqp_opt_join_cost_based.cpp
    kqp_opt_join_tree_node.cpp
    kqp_opt_predicate_normalize.cpp
    kqp_opt_predicate_selectivity.cpp
    kqp_opt_stat_kqp.cpp
)

CHECK_DEPENDENT_DIRS(DENY PEERDIRS
    ydb/library/yql/dq
    yql/essentials/core/dq_integration
)

END()

RECURSE_FOR_TESTS(ut)
