UNITTEST_FOR(ydb/core/kqp)

SIZE(MEDIUM)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

SRCS(
    view_ut.cpp
)

PEERDIR(
    ydb/core/kqp/ut/common
    yql/essentials/sql
    yql/essentials/sql/v1/translation
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yql/essentials/sql/v1/proto_parser/antlr4
    yql/essentials/sql/v1/proto_parser/antlr4_ansi
    yql/essentials/utils/log

    ydb/core/testlib/basics/default
)

DATA(arcadia/ydb/core/kqp/ut/view/input)

YQL_LAST_ABI_VERSION()

END()
