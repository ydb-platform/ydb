UNITTEST_FOR(ydb/core/kqp/arrow_memory_pool)

SIZE(SMALL)

SRCS(
    kqp_arrow_memory_pool_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/comp_nodes/operator_memory_quota
    yql/essentials/minikql
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
