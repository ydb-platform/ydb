LIBRARY()

SRCS(
    external_data_source_utils.cpp
    external_table_utils.cpp
    query_references.cpp
    query_utils.cpp
    replication_utils.cpp
    streaming_query_utils.cpp
    util.cpp
    view_utils.cpp
)

PEERDIR(
    library/cpp/protobuf/util
    ydb/library/sql_identifier
    ydb/public/lib/ydb_cli/common
    ydb/public/lib/ydb_cli/dump/util/compatibility
    ydb/public/sdk/cpp/src/client/cms
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/types/status
    yql/essentials/ast
    yql/essentials/core/sql_types
    yql/essentials/parser/lexer_common
    yql/essentials/parser/proto_ast/gen/v1_antlr4
    yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4
    yql/essentials/public/udf
    yql/essentials/sql/settings
    yql/essentials/sql/v1/format
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yql/essentials/sql/v1/proto_parser
    yql/essentials/sql/v1/proto_parser/antlr4
    yql/essentials/sql/v1/proto_parser/antlr4_ansi
)

END()

RECURSE_FOR_TESTS(
    ut
)
