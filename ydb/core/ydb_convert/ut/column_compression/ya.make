UNITTEST()

YQL_LAST_ABI_VERSION()

SRCS(
    column_compression_ut.cpp
)

PEERDIR(
    contrib/libs/zstd
    ydb/core/ydb_convert
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

END()
