LIBRARY()

SET(antlr_output ${ARCADIA_BUILD_ROOT}/${MODDIR})

SET(antlr_templates ${antlr_output}/org/antlr/v4/tool/templates/codegen)

SET(sql_grammar ${antlr_output}/SQLv1Antlr4.g)

SET(ANTLR_PACKAGE_NAME NSQLv1Generated)

SET(ANTLR_AST_NAME TSQLv1ParserAST)

CONFIGURE_FILE(
    ${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/org/antlr/v4/tool/templates/codegen/Java/Java.stg.in
         ${antlr_templates}/Java/Java.stg
)

IF (EXPORT_CMAKE)
    MANUAL_GENERATION(${sql_grammar})
ELSE()
    SET(GRAMMAR_STRING_CORE_SINGLE
        "\"~(['#BACKSLASH#]) | (BACKSLASH .)\""
    )
    SET(GRAMMAR_STRING_CORE_DOUBLE
        "\"~([#DOUBLE_QUOTE##BACKSLASH#]) | (BACKSLASH .)\""
    )
    SET(GRAMMAR_MULTILINE_COMMENT_CORE "\".\"")
    CONFIGURE_FILE(${ARCADIA_ROOT}/yql/essentials/sql/v1/SQLv1Antlr4.g.in ${sql_grammar})
ENDIF()

RUN_ANTLR4(
    ${sql_grammar}
    -lib
    .
    -no-listener
    -o
    ${antlr_output}
    -Dlanguage=Java
    IN
    ${sql_grammar}
    ${antlr_templates}/Java/Java.stg
    OUT_NOAUTO
    SQLv1Antlr4Parser.proto
    CWD
    ${antlr_output}
)

RUN_PYTHON3(
    ${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/gen/proto_fwd.py SQLv1Antlr4Parser.proto
        SQLv1Antlr4Parser.pb.fwd.h
    IN SQLv1Antlr4Parser.proto
    OUT SQLv1Antlr4Parser.pb.fwd.h
)

END()
