UNITTEST()

YQL_LAST_ABI_VERSION()

SRCS(
    external_data_source_description_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/ydb_convert
    ydb/public/lib/ydb_cli/dump/util
    yql/essentials/ast
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

END()
