G_BENCHMARK()

SRCS(
    main.cpp
)

PEERDIR(
    yql/essentials/sql/v1/lexer
    yql/essentials/sql/v1/lexer/antlr4_pure
    yql/essentials/sql/v1/lexer/antlr4_pure_ansi
    yql/essentials/sql/v1/ide/completion
    yql/essentials/sql/v1/ide/completion/name/service/ranking
    yql/essentials/sql/v1/ide/completion/name/service/static/impl
    yql/essentials/sql/v1/ide/pure_ast
    yql/essentials/utils/string
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
