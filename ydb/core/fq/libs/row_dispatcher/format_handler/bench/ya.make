PROGRAM(json-projection-bench)

SRCS(main.cpp)

PEERDIR(
    ydb/core/fq/libs/row_dispatcher/format_handler
    ydb/core/fq/libs/row_dispatcher/format_handler/parsers
    ydb/core/fq/libs/row_dispatcher/format_handler/ut/common
    ydb/library/yql/dq/actors
    ydb/core/fq/libs/row_dispatcher/purecalc_no_pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
