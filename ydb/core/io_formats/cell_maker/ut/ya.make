UNITTEST_FOR(ydb/core/io_formats/cell_maker)

SIZE(SMALL)

PEERDIR(
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    cell_maker_ut.cpp
)

END()
