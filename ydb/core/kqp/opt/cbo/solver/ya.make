YQL_LIBRARY()

PEERDIR(
    library/cpp/containers/stack_vector
    ydb/core/kqp/expr_nodes
    ydb/core/kqp/opt/cbo
    ydb/library/yql/dq/common
    ydb/library/yql/dq/expr_nodes
    ydb/library/yql/dq/opt/core
    ydb/library/yql/dq/proto
    ydb/library/yql/dq/type_ann
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/dq_integration
    yql/essentials/core/expr_nodes_gen
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/public/decimal
)

SRCS(
    kqp_opt_cbo_latency_predictor.cpp
    kqp_opt_conflict_rules_collector.cpp
    kqp_opt_join.cpp
    kqp_opt_join_cbo_factory.cpp
    kqp_opt_join_cost_based.cpp
    kqp_opt_join_tree_node.cpp
    kqp_opt_predicate_normalize.cpp
    kqp_opt_predicate_selectivity.cpp
    kqp_opt_stat.cpp
)

END()

RECURSE_FOR_TESTS(ut)
