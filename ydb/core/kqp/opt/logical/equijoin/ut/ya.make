UNITTEST_FOR(ydb/core/kqp/opt/logical/equijoin)

SRCS(
    kqp_opt_equi_join_cbo_ut.cpp
)

PEERDIR(
    ydb/core/kqp/opt/cbo
    yql/essentials/providers/common/provider
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/stub
)

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

END()
