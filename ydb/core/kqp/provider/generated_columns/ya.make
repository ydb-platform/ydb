YQL_LIBRARY()

SRCS(
    column_expression.cpp
    column_expression_sql.cpp
    generated_column.cpp
    row_expression_dependencies.cpp
    row_expression_determinism.cpp
    row_expression_udf_determinism.cpp
)

PEERDIR(
    ydb/core/kqp/common/pg_policy
    ydb/core/kqp/common/udf_determinism
    ydb/core/kqp/sql
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/expr_nodes
    yql/essentials/core/langver
    yql/essentials/core/sql_types
    yql/essentials/core/type_ann
    yql/essentials/minikql
    yql/essentials/providers/common/schema/expr
    yql/essentials/sql
    yql/essentials/sql/settings
    yql/essentials/sql/v1/proto_parser
    yql/essentials/sql/v1/translation
)

END()

RECURSE_FOR_TESTS(ut)
