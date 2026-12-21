UNITTEST_FOR(ydb/core/kqp/common/column_expression_validation)

SRCS(client_ut.cpp)

PEERDIR(
    ydb/core/testlib/basics/core
    ydb/core/tx/scheme_cache
    yql/essentials/sql/pg_dummy
)

END()
