UNITTEST_FOR(ydb/core/tx/schemeshard/common)

SIZE(SMALL)

PEERDIR(
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

SRCS(
    validation_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
