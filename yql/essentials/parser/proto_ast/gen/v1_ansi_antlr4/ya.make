LIBRARY()

PEERDIR (
    yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4
    yql/essentials/parser/proto_ast/antlr4
)

SET(antlr_output ${ARCADIA_BUILD_ROOT}/${MODDIR})
SET(antlr_templates ${antlr_output}/org/antlr/v4/tool/templates/codegen)
SET(sql_grammar ${antlr_output}/SQLv1Antlr4.g)

SET(ANTLR_PACKAGE_NAME NSQLv1Generated)
SET(ANTLR_AST_NAME TSQLv1ParserAST)
SET(ANTLR_PARSER_NAME SQLv1Antlr4Parser)
SET(PROTOBUF_HEADER_PATH yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4)
SET(PROTOBUF_SUFFIX_PATH .pb.main.h)

SET(LEXER_PARSER_NAMESPACE NALPAnsiAntlr4)

CONFIGURE_FILE(${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/org/antlr/v4/tool/templates/codegen/Cpp/Cpp.stg.in ${antlr_templates}/Cpp/Cpp.stg)
CONFIGURE_FILE(${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/org/antlr/v4/tool/templates/codegen/Cpp/Files.stg.in ${antlr_templates}/Cpp/Files.stg)

IF(EXPORT_CMAKE)
    MANUAL_GENERATION(${sql_grammar})
ELSE()
    # For exporting CMake this vars fill in epilogue.cmake
    SET(GRAMMAR_STRING_CORE_SINGLE "\"~([']) | (QUOTE_SINGLE QUOTE_SINGLE)\"")
    SET(GRAMMAR_STRING_CORE_DOUBLE "\"~([#DOUBLE_QUOTE#]) | (QUOTE_DOUBLE QUOTE_DOUBLE)\"")
    SET(GRAMMAR_MULTILINE_COMMENT_CORE "\"MULTILINE_COMMENT | .\"")

    CONFIGURE_FILE(${ARCADIA_ROOT}/yql/essentials/sql/v1/SQLv1Antlr4.g.in ${sql_grammar})
ENDIF()

NO_COMPILER_WARNINGS()

ADDINCL(
    GLOBAL contrib/libs/antlr4_cpp_runtime/src
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/org/antlr/v4/tool/templates/codegen/ya.make.incl)

RUN_ANTLR4(
    ${sql_grammar}
    -no-listener
    -package NALPAnsiAntlr4
    -lib .
    -o ${antlr_output}
    IN ${sql_grammar} ${antlr_templates}/Cpp/Cpp.stg ${antlr_templates}/Cpp/Files.stg
    OUT SQLv1Antlr4Lexer.cpp SQLv1Antlr4Parser.h SQLv1Antlr4Lexer.h
    OUT_NOAUTO SQLv1Antlr4Parser.cpp
    OUTPUT_INCLUDES
    ${PROTOBUF_HEADER_PATH}/SQLv1Antlr4Parser.pb.main.h
    ${STG_INCLUDES}
    CWD ${antlr_output}
)

# Keep the public parser header and compile independent groups of complete rules.
SET(parser_sources
    SQLv1Antlr4Parser.core.cpp
    SQLv1Antlr4Parser.rules0.cpp
    SQLv1Antlr4Parser.rules1.cpp
    SQLv1Antlr4Parser.rules2.cpp
    SQLv1Antlr4Parser.rules3.cpp
    SQLv1Antlr4Parser.rules4.cpp
    SQLv1Antlr4Parser.rules5.cpp
    SQLv1Antlr4Parser.rules6.cpp
    SQLv1Antlr4Parser.rules7.cpp
    SQLv1Antlr4Parser.rules8.cpp
    SQLv1Antlr4Parser.rules9.cpp
)

RUN_PYTHON3(
    ${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/gen/multiparser.py
    SQLv1Antlr4Parser.cpp ${antlr_output} 10
    IN SQLv1Antlr4Parser.cpp
    OUT_NOAUTO ${parser_sources}
    OUTPUT_INCLUDES
    SQLv1Antlr4Parser.h
    ${PROTOBUF_HEADER_PATH}/SQLv1Antlr4Parser.pb.main.h
    ${STG_INCLUDES}
    CWD ${antlr_output}
)

SRCS(${parser_sources})

END()
