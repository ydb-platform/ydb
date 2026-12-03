LIBRARY()

PEERDIR(
    yql/essentials/utils
    yql/essentials/parser/lexer_common
    yql/essentials/parser/proto_ast/collect_issues
    yql/essentials/parser/proto_ast/gen/v1_proto_fwd_antlr4
    yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4
)

SRCS(
    parse_tree.cpp
    proto_parser.cpp
    range.cpp
    reflection.cpp
    statement.cpp
    token.cpp
)

PEERDIR_FROM_POLICY(
    ALLOW
    cml/util/yql_validate_metric/lib
)

END()

RECURSE(
    antlr4
    antlr4_ansi
    benchmark
    check
)

RECURSE_FOR_TESTS(
    ut
)
