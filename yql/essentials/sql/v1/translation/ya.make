YQL_LIBRARY()

PEERDIR(
    library/cpp/charset/lite
    library/cpp/enumbitset
    library/cpp/json
    library/cpp/yson/node
    yql/essentials/minikql
    yql/essentials/public/udf
    yql/essentials/sql/settings
    yql/essentials/core/issue
    yql/essentials/core/langver
    yql/essentials/public/issue/protos
    yql/essentials/core/spark_meta
    yql/essentials/core/sql_types
    yql/essentials/parser/lexer_common
    yql/essentials/parser/proto_ast/collect_issues
    yql/essentials/parser/proto_ast/gen/v1_proto_fwd_antlr4
    yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4
    yql/essentials/parser/pg_catalog
    yql/essentials/sql/v1/lexer
    yql/essentials/sql/v1/proto_parser
    # for lexer tokens
    yql/essentials/parser/proto_ast/gen/v1_antlr4
)

SRCS(
    aggregation.cpp
    builtin.cpp
    checksum.cpp
    context.cpp
    ddl_backup.cpp
    ddl_identity.cpp
    ddl_replication.cpp
    ddl_resource_pool.cpp
    ddl_session.cpp
    ddl_streaming_query.cpp
    ddl_symlink.cpp
    ddl_topic.cpp
    ddl_transfer.cpp
    join.cpp
    insert.cpp
    list_builtin.cpp
    match_recognize.cpp
    namespace.cpp
    node.cpp
    result.cpp
    secret_settings.cpp
    select_yql.cpp
    select_yql_aggregation.cpp
    select_yql_window.cpp
    select.cpp
    source.cpp
    sql.cpp
    sql_call_expr.cpp
    sql_checksum.cpp
    sql_ddl_backup.cpp
    sql_ddl_identity.cpp
    sql_ddl_module.cpp
    sql_ddl_replication.cpp
    sql_ddl_resource_pool.cpp
    sql_ddl_session.cpp
    sql_ddl_streaming_query.cpp
    sql_ddl_symlink.cpp
    sql_ddl_topic.cpp
    sql_ddl_transfer.cpp
    sql_expression.cpp
    sql_flatten.cpp
    sql_group_by.cpp
    sql_match_recognize.cpp
    sql_into_tables.cpp
    sql_query.cpp
    sql_select_window.cpp
    sql_select_yql.cpp
    sql_select.cpp
    sql_translation.cpp
    sql_values.cpp
    query.cpp
    object_processing.cpp
    antlr_token.cpp
    sql_call_param.cpp
)

GENERATE_ENUM_SERIALIZATION(match_recognize.h)

GENERATE_ENUM_SERIALIZATION(node.h)

GENERATE_ENUM_SERIALIZATION(sql_call_param.h)

PEERDIR_FROM_POLICY(
    ALLOW
    logos/projects/ads/mldwh/querygen
    toloka/analytics/programs/yql_parser
)

END()

RECURSE(
    perf
)

RECURSE_FOR_TESTS(
    ut
)
