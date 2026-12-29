UNITTEST()

SRCS(
    kqp_expression_explain_ut.cpp
    kqp_read_ranges_ut.cpp
)

PEERDIR(
    ydb/core/kqp/opt
    ydb/core/kqp/opt/rbo
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

END()
