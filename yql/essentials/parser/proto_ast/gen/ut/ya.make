PY3TEST()

PY_SRCS(
    ${ARCADIA_ROOT}/yql/essentials/parser/proto_ast/gen/proto_fwd.py=yql.essentials.parser.proto_ast.gen.proto_fwd
)

TEST_SRCS(
    test_proto_fwd.py
)

END()
