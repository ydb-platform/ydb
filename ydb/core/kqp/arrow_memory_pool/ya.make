YQL_LIBRARY()

SRCS(
    kqp_arrow_memory_pool.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/comp_nodes/operator_memory_quota
    yql/essentials/minikql
)

END()

RECURSE_FOR_TESTS(
    ut
)
