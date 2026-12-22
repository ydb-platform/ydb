UNITTEST()

SIZE(SMALL)

SRCS(
    replication_utils_ut.cpp
    streaming_query_utils_ut.cpp
    view_utils_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/public/api/protos
    ydb/public/lib/ydb_cli/dump/util
    ydb/public/sdk/cpp/src/client/draft
    yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4
    yql/essentials/public/issue
    yql/essentials/public/udf
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql
    yql/essentials/sql/pg_dummy
    yql/essentials/sql/settings
    yql/essentials/sql/v1/translation
)

END()
