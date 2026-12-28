# Frontend phases share an owning AST and semantic side tables. Depend on the
# existing grammar and YQL type rules rather than introducing another SQL
# grammar or an independent implementation of scalar typing.
LIBRARY()

SRCS(
    kqp_ast_builder.cpp
    kqp_new_parser.cpp
    kqp_name_resolver.cpp
    kqp_pragma.cpp
    kqp_expr_lowering.cpp
    kqp_type_annotation.cpp
    kqp_query_sharing.cpp
)

PEERDIR(
    contrib/libs/antlr4_cpp_runtime
    library/cpp/time_provider
    ydb/core/kqp/tracing
    yql/essentials/ast
    yql/essentials/core/sql_types
    yql/essentials/core/type_ann
    yql/essentials/public/udf
    yql/essentials/minikql
    ydb/core/kqp/host/new_parser/grammar/default
    ydb/core/kqp/host/new_parser/grammar/ansi
    yql/essentials/parser/common/antlr4
    yql/essentials/public/issue
    yql/essentials/sql/settings
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    rbo
)
