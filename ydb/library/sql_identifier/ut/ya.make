UNITTEST_FOR(ydb/library/sql_identifier)

SRCS(
    sql_identifier_ut.cpp
)

PEERDIR(
    ydb/library/sql_identifier/yql
    yql/essentials/ast
    yql/essentials/parser/lexer_common
    yql/essentials/public/issue
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
)

END()
