#!/usr/bin/env python3

import argparse
import ast
from pathlib import Path
import re
import subprocess
import sys

WRAPPER = "yql/essentials/parser/pg_wrapper"
MANIFEST = "yql/essentials/parser/pg_catalog/ya.make"
CATALOG = f"{WRAPPER}/postgresql/src/include/catalog"
TOKEN = re.compile(r"\s+|\#[^\n]*|'(?:\\.|[^'\\])*'|=>|[A-Za-z_][A-Za-z_0-9]*|[][{},]")
IDENTITY_FIELDS = {
    "pg_proc.dat": ("pronamespace", "proname", "proargtypes"),
    "pg_operator.dat": ("oprnamespace", "oprname", "oprleft", "oprright"),
    "pg_type.dat": ("typnamespace", "typname"),
    "pg_opfamily.dat": ("opfnamespace", "opfmethod", "opfname"),
    "pg_opclass.dat": ("opcnamespace", "opcmethod", "opcname"),
    "pg_am.dat": ("amname",),
    "pg_collation.dat": ("collnamespace", "collname", "collencoding"),
    "pg_conversion.dat": ("connamespace", "conname"),
    "pg_language.dat": ("lanname",),
}


def parse_catalog(text):
    """Read PostgreSQL's single-quoted catalog records without evaluating Perl."""
    tokens = []
    position = 0
    while position < len(text):
        match = TOKEN.match(text, position)
        if match is None:
            raise ValueError(f"Unsupported catalog syntax at offset {position}")
        token = match.group()
        position = match.end()
        if token.isspace() or token.startswith("#"):
            continue
        if token.startswith("'"):
            token = repr(re.sub(r"\\(['\\])", r"\1", token[1:-1]))
        elif token == "=>":
            token = ":"
        elif token[0].isalpha() or token[0] == "_":
            token = repr(token)
        tokens.append(token)
    records = ast.literal_eval("".join(tokens))
    if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
        raise ValueError("Expected a list of catalog records")
    return records


def entity_name(filename, row):
    fields = IDENTITY_FIELDS[filename]
    values = []
    for field in fields:
        if field.endswith("namespace"):
            value = row.get(field, "pg_catalog")
        elif field in ("oprleft", "oprright"):
            value = row.get(field, "0")
        else:
            value = row[field]
        values.append(" ".join(value.split()))
    return " / ".join(values)


def catalog_oids(filename, text):
    entities = {}
    seen_oids = set()
    for row in parse_catalog(text):
        for field in ("oid", "array_type_oid"):
            if field not in row:
                continue
            name = entity_name(filename, row)
            if field == "array_type_oid":
                name += " (array type)"
            oid = int(row[field])
            if name in entities or oid in seen_oids:
                raise ValueError(f"Duplicate entity or OID in {filename}: {name}, {oid}")
            entities[name] = oid
            seen_oids.add(oid)
    return entities


def compare_catalog(filename, before, after):
    old = catalog_oids(filename, before)
    new = catalog_oids(filename, after)
    added = len(set(new.values()) - set(old.values()))
    removed = len(set(old.values()) - set(new.values()))
    changed = [name for name in sorted(old.keys() & new.keys()) if old[name] != new[name]]
    counts = []
    if added:
        counts.append(f"added {added}")
    if removed:
        counts.append(f"removed {removed}")
    if not counts and not changed:
        return []
    lines = [f"{filename}:" + (" " + ", ".join(counts) if counts else "")]
    lines.extend(f"  {name}: {old[name]} -> {new[name]}" for name in changed)
    return lines


def read_revision(revision, path, cwd):
    return subprocess.run(
        ["arc", "show", f"{revision}:{path}"],
        cwd=cwd,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    ).stdout


def report(commit=None):
    wrapper = Path(__file__).resolve().parent
    before = f"{commit}^" if commit else "HEAD"
    manifest = (
        read_revision(commit, MANIFEST, wrapper) if commit else (wrapper.parent / "pg_catalog/ya.make").read_text()
    )
    filenames = sorted(set(re.findall(r"RESOURCE\(\S+\.dat\s+(\w+\.dat)\s*\)", manifest)))
    if not filenames:
        raise ValueError("No .dat resources found in pg_catalog/ya.make")
    lines = []
    for filename in filenames:
        path = f"{CATALOG}/{filename}"
        old = read_revision(before, path, wrapper)
        new = (
            read_revision(commit, path, wrapper)
            if commit
            else (wrapper / "postgresql/src/include/catalog" / filename).read_text()
        )
        lines.extend(compare_catalog(filename, old, new))
    return lines


def main(argv=None):
    parser = argparse.ArgumentParser(description="Report OID changes in catalogs consumed by pg_catalog.")
    parser.add_argument(
        "--commit", metavar="REV", help="compare REV's first parent with REV (default: HEAD vs working copy)"
    )
    args = parser.parse_args(argv)
    try:
        lines = report(args.commit)
    except (OSError, ValueError, SyntaxError, KeyError, subprocess.CalledProcessError) as error:
        detail = error.stderr.strip() if isinstance(error, subprocess.CalledProcessError) else str(error)
        print(f"Cannot compare catalog OIDs: {detail}", file=sys.stderr)
        return 1
    print("\n".join(lines) if lines else "No OID changes.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
