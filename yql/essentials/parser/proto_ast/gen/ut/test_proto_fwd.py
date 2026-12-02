import pytest

from yql.essentials.parser.proto_ast.gen.proto_fwd import generate_fwd


def test_nested_messages_and_oneof_scopes():
    header = generate_fwd("""
        package NSQLv1Generated;
        message TToken {}
        message TRule_start {
            message TAlt1 {
                message TBlock1 {}
            }
            oneof Alt {
                TAlt1 Alt1 = 1;
            }
            message TBlock2 {}
        }
        message TSQLv1ParserAST {}
        """)

    assert "namespace NSQLv1Generated {" in header
    assert "class TToken;" in header
    assert "class TRule_start;" in header
    assert "class TRule_start_TAlt1;" in header
    assert "class TRule_start_TAlt1_TBlock1;" in header
    assert "class TRule_start_TBlock2;" in header
    assert "class TSQLv1ParserAST;" in header
    assert "#include" not in header


def test_comments_and_strings_do_not_declare_messages_or_change_scopes():
    header = generate_fwd(r'''
        package NSQLv1Generated;
        // message TLineComment {
        /* message TBlockComment { } */
        option ignored = "escaped \" message TString {";
        message TToken {}
        ''')

    assert "class TToken;" in header
    assert "TLineComment" not in header
    assert "TBlockComment" not in header
    assert "TString" not in header


def test_declaration_order_does_not_depend_on_rule_order():
    assert generate_fwd("package N; message TB {} message TA {}") == generate_fwd(
        "package N; message TA {} message TB {}"
    )


@pytest.mark.parametrize(
    "schema",
    [
        "package N; message TToken {",
        "package N; message TToken {} }",
        "message TToken {}",
        "package N;",
    ],
)
def test_incomplete_schemas_are_rejected(schema):
    with pytest.raises(ValueError):
        generate_fwd(schema)
