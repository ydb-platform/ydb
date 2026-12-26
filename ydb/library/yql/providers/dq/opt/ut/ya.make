UNITTEST_FOR(ydb/library/yql/providers/dq/opt)

SRCS(
    cbo_provider_context_ut.cpp
)

PEERDIR(
    ydb/library/yql/dq/opt
    ydb/library/yql/providers/dq/common
    yql/essentials/core
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg
)

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

END()
