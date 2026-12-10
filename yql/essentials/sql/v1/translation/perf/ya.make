G_BENCHMARK()

SRCS(
    parse.cpp
)

PEERDIR(
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yql/essentials/sql/v1/proto_parser/antlr4
    yql/essentials/sql/v1/proto_parser/antlr4_ansi
    yql/essentials/sql/v1/translation
    yql/essentials/sql/pg_dummy
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
