UNITTEST_FOR(ydb/library/yql/dq/constraints)

SRCS(
    dq_constraints_ut.cpp
)

PEERDIR(
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
