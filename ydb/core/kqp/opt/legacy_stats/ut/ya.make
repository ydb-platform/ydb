UNITTEST_FOR(ydb/core/kqp/opt/legacy_stats)

SRCS(
    kqp_stats_inference_ut.cpp
)

PEERDIR(
    ydb/core/kqp/opt/cbo
    ydb/library/yql/dq/expr_nodes
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/stub
)

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

END()
