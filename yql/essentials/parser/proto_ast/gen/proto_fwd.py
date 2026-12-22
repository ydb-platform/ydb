"""Generate C++ message declarations from a parse-tree protobuf schema."""

import argparse
import re
from pathlib import Path

PROTO_TOKENS = re.compile(
    r'(?P<comment>//[^\n]*|/\*.*?\*/)|'
    r'(?P<string>"(?:\\.|[^"\\])*")|'
    r'\bpackage\s+(?P<package>[\w.]+)\s*;|'
    r'\bmessage\s+(?P<message>\w+)\s*\{|'
    r'(?P<brace>[{}])',
    re.DOTALL,
)


def generate_fwd(schema):
    """Read the schema emitted by Java.stg.in, not arbitrary protobuf syntax."""
    namespace = None
    scopes = []
    declarations = []

    for token in PROTO_TOKENS.finditer(schema):
        if token.group("package"):
            namespace = token.group("package").replace(".", "::")
        elif token.group("message"):
            scopes.append(token.group("message"))
            # Protoc joins containing message names with underscores in C++.
            declarations.append("_".join(name for name in scopes if name is not None))
        elif token.group("brace") == "{":
            scopes.append(None)
        elif token.group("brace") == "}":
            if not scopes:
                raise ValueError("Unexpected closing brace in parse-tree schema")
            scopes.pop()

    if scopes:
        raise ValueError("Unclosed scope in parse-tree schema")
    if not namespace or not declarations:
        raise ValueError("Expected a package and messages in parse-tree schema")

    lines = [
        "// Generated from the parse-tree protobuf schema. Do not edit.",
        "#pragma once",
        "",
        f"namespace {namespace} {{",
        "",
        *(f"class {name};" for name in sorted(declarations)),
        "",
        f"}} // namespace {namespace}",
        "",
    ]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("schema", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(generate_fwd(args.schema.read_text()))


if __name__ == "__main__":
    main()
