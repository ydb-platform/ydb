UNITTEST_FOR(ydb/core/kqp/provider/generated_columns)

SRCS(generated_column_ut.cpp)

PEERDIR(
    yql/essentials/core
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

YQL_LAST_ABI_VERSION()

END()
