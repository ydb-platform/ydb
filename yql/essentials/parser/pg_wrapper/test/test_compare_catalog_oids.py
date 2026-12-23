import importlib.util
from pathlib import Path
import re
import subprocess

import pytest
import yatest.common


@pytest.fixture
def tool():
    path = yatest.common.source_path("yql/essentials/parser/pg_wrapper/compare_catalog_oids.py")
    spec = importlib.util.spec_from_file_location("compare_catalog_oids", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def proc(oid, name="f", args=""):
    return f"{{ oid => '{oid}', proname => '{name}', proargtypes => '{args}' }}"


def catalog(*rows):
    return "[" + ",\n".join(rows) + "]"


@pytest.mark.parametrize(
    "before,after,expected",
    [
        ("[]", "[]", []),
        (catalog(proc(0)), catalog(proc(0)), []),
        ("[]", catalog(proc(0)), ["pg_proc.dat: added 1"]),
        (catalog(proc(0)), "[]", ["pg_proc.dat: removed 1"]),
        (
            catalog(proc(0)),
            catalog(proc(1)),
            ["pg_proc.dat: added 1, removed 1", "  pg_catalog / f / : 0 -> 1"],
        ),
        (
            catalog(proc(1, "f"), proc(2, "g")),
            catalog(proc(2, "f"), proc(1, "g")),
            ["pg_proc.dat:", "  pg_catalog / f / : 1 -> 2", "  pg_catalog / g / : 2 -> 1"],
        ),
        (catalog(proc(1, args="int4")), catalog(proc(1, args="text")), []),
    ],
)
def test_counts_and_changed_entities(tool, before, after, expected):
    assert tool.compare_catalog("pg_proc.dat", before, after) == expected


def test_overloads_and_order(tool):
    before = catalog(proc(1, args="int4"), proc(2, args="text"), proc(3, args="int4 text"))
    after = catalog(proc(3, args="int4  text"), proc(4, args="text"), proc(1, args="int4"))
    assert tool.compare_catalog("pg_proc.dat", before, after) == [
        "pg_proc.dat: added 1, removed 1",
        "  pg_catalog / f / text: 2 -> 4",
    ]


@pytest.mark.parametrize(
    "filename,fields",
    [
        ("pg_operator.dat", "oprname => '+', oprleft => 'int4', oprright => 'int4'"),
        ("pg_opfamily.dat", "opfname => 'integer_ops', opfmethod => 'btree'"),
        ("pg_opclass.dat", "opcname => 'int4_ops', opcmethod => 'btree'"),
        ("pg_collation.dat", "collname => 'C', collencoding => '-1'"),
        ("pg_am.dat", "amname => 'btree'"),
        ("pg_conversion.dat", "conname => 'utf8_to_ascii'"),
        ("pg_language.dat", "lanname => 'sql'"),
    ],
)
def test_named_catalogs(tool, filename, fields):
    before = catalog("{ oid => '1', " + fields + " }")
    after = catalog("{ oid => '2', " + fields + " }")
    lines = tool.compare_catalog(filename, before, after)
    assert lines[0] == f"{filename}: added 1, removed 1"
    assert lines[1].endswith(": 1 -> 2")


def test_array_type_oids(tool):
    before = catalog("{ oid => '16', array_type_oid => '1000', typname => 'bool' }")
    after = catalog("{ oid => '16', array_type_oid => '1001', typname => 'bool' }")
    assert tool.compare_catalog("pg_type.dat", before, after) == [
        "pg_type.dat: added 1, removed 1",
        "  pg_catalog / bool (array type): 1000 -> 1001",
    ]


def test_catalog_without_declared_oids(tool):
    assert tool.compare_catalog("pg_aggregate.dat", "[]", "[{ aggfnoid => 'avg(int8)' }]") == []


def test_perl_strings_and_comments(tool):
    text = r"""[
    # { oid => '999' } is a comment
    { oid => '0', typname => 'odd#{}name',
      descr => 'escaped \'quote\', backslash \\, literal \n', },
    ]"""
    assert tool.parse_catalog(text) == [
        {"oid": "0", "typname": "odd#{}name", "descr": "escaped 'quote', backslash \\, literal \\n"}
    ]


@pytest.mark.parametrize("text", ["", "[", "[do_something()]", "{}", "[42]"])
def test_invalid_input(tool, text):
    with pytest.raises((ValueError, SyntaxError)):
        tool.parse_catalog(text)


@pytest.mark.parametrize("rows", [(proc(1), proc(1, "g")), (proc(1), proc(2))])
def test_duplicates(tool, rows):
    with pytest.raises(ValueError, match="Duplicate"):
        tool.catalog_oids("pg_proc.dat", catalog(*rows))


def test_real_catalogs(tool):
    manifest = Path(yatest.common.source_path(tool.MANIFEST)).read_text()
    files = re.findall(r"RESOURCE\(\S+\.dat\s+(\w+\.dat)\s*\)", manifest)
    assert files
    for filename in files:
        text = Path(yatest.common.source_path(f"{tool.CATALOG}/{filename}")).read_text()
        assert tool.compare_catalog(filename, text, text) == []


@pytest.mark.parametrize("commit", [None, "revision"])
def test_cli_modes_are_informational(tool, tmp_path, monkeypatch, capsys, commit):
    wrapper = tmp_path / "pg_wrapper"
    catalog_path = wrapper / "postgresql/src/include/catalog"
    catalog_path.mkdir(parents=True)
    manifest_path = tmp_path / "pg_catalog/ya.make"
    manifest_path.parent.mkdir()
    manifest = "RESOURCE(any/pg_proc.dat pg_proc.dat)\n"
    manifest_path.write_text(manifest)
    (catalog_path / "pg_proc.dat").write_text(catalog(proc(2)))
    monkeypatch.setattr(tool, "__file__", str(wrapper / "compare_catalog_oids.py"))
    calls = []

    def read_revision(revision, path, cwd):
        calls.append((revision, path))
        assert cwd == wrapper
        if path == tool.MANIFEST:
            assert revision == commit
            return manifest
        assert path == f"{tool.CATALOG}/pg_proc.dat"
        assert revision in (["revision^", "revision"] if commit else ["HEAD"])
        return catalog(proc(2 if revision == "revision" else 1))

    monkeypatch.setattr(tool, "read_revision", read_revision)
    assert tool.main(["--commit", commit] if commit else []) == 0
    assert capsys.readouterr().out == "pg_proc.dat: added 1, removed 1\n  pg_catalog / f / : 1 -> 2\n"
    assert len(calls) == (3 if commit else 1)


def test_cli_no_changes(tool, monkeypatch, capsys):
    monkeypatch.setattr(tool, "report", lambda commit: [])
    assert tool.main([]) == 0
    assert capsys.readouterr().out == "No OID changes.\n"


def test_arc_error_is_not_reported_as_no_changes(tool, monkeypatch, capsys):
    def fail(commit):
        raise subprocess.CalledProcessError(1, ["arc", "show"], stderr="unknown revision")

    monkeypatch.setattr(tool, "report", fail)
    assert tool.main(["--commit", "missing"]) == 1
    output = capsys.readouterr()
    assert not output.out
    assert "unknown revision" in output.err
