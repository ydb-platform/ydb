"""ParseFromYdb must read the physical ClickHouse column type.

The declared result members are optional. Incoming native blocks may still
contain ordinary non-nullable columns. The UDF should convert those values
instead of treating the column as ColumnNullable.
"""

import os
import struct

import pytest

from udf_test_common import facade_runner


RUNNER_FACTORY = facade_runner(
    prov="yt",
    cfg_dir=os.getenv("YQL_CONFIG_DIR") or "yql/essentials/cfg/udf_test",
)


def _write_varuint(value):
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _write_string(value):
    data = value.encode()
    return _write_varuint(len(data)) + data


def _native_block(columns):
    # BlockInfo: is_overflows=false, bucket_num=-1, then terminator 0.
    block = b"\x01\x00\x02\xff\xff\xff\xff\x00"
    num_rows = len(columns[0][1]) if columns else 0
    block += _write_varuint(len(columns))
    block += _write_varuint(num_rows)
    for name, values, nullable in columns:
        assert len(values) == num_rows
        block += _write_string(name)
        block += _write_string("Nullable(UInt64)" if nullable else "UInt64")
        if nullable:
            block += bytes(1 if value is None else 0 for value in values)
        for value in values:
            block += struct.pack("<Q", 0 if value is None else value)
    return block


def _native_uint64_block(values, nullable=False):
    return _native_block([("id", values, nullable)])


def _sql_bytes(data):
    return '"' + "".join("\\x%02x" % byte for byte in data) + '"'


def _run(program, expect_error=False):
    return RUNNER_FACTORY("unknown").yql_exec(
        program=program,
        run_sql=True,
        check_error=not expect_error,
        require_udf_resolver=True,
        scan_udfs=True,
    )


def _parse_program(block, declared_type, expected=None):
    program = f"""
$block = {_sql_bytes(block)};
$parse = YQL::Udf(
    AsAtom("ClickHouseClient.ParseFromYdb"),
    Void(),
    Struct<'id':{declared_type}>
);
$actual = ListMap(Yql::Collect($parse(Yql::Iterator(AsList($block)))), ($row) -> ($row.id));
"""
    if expected is None:
        return program + "SELECT $actual AS actual;\n"
    return program + f"""
$expected = {expected};
SELECT Ensure(
    "OK",
    StablePickle($actual) == StablePickle($expected),
    "unexpected ParseFromYdb rows"
) AS result;
"""


@pytest.mark.parametrize("nullable", [False, True])
def test_parse_from_ydb_uint64(nullable):
    block = _native_uint64_block((1, 42), nullable=nullable)
    expected = "[Just(1ul), Just(42ul)]"
    result = _run(_parse_program(block, "Uint64?", expected))
    assert result.execution_result.exit_code == 0, result.std_err
    assert '"OK"' in result.results, result.results


def test_parse_from_ydb_nullable_with_null():
    block = _native_uint64_block((1, None, 42), nullable=True)
    expected = "[Just(1ul), Nothing(Uint64?), Just(42ul)]"
    result = _run(_parse_program(block, "Uint64?", expected))
    assert result.execution_result.exit_code == 0, result.std_err
    assert '"OK"' in result.results, result.results


def test_parse_from_ydb_rejects_non_optional_member():
    block = _native_uint64_block((1,), nullable=False)
    result = _run(_parse_program(block, "Uint64"), expect_error=True)
    assert result.execution_result.exit_code != 0
    diagnostics = (result.std_err or "") + "\n" + (result.execution_result.std_err or "")
    assert "Incompatible column" in diagnostics, diagnostics


def test_parse_from_ydb_rejects_column_count_mismatch():
    block = _native_block([("id", (1,), False), ("extra", (2,), False)])
    result = _run(_parse_program(block, "Uint64?"), expect_error=True)
    assert result.execution_result.exit_code != 0
    diagnostics = (result.std_err or "") + "\n" + (result.execution_result.std_err or "")
    assert "Block column count mismatch" in diagnostics, diagnostics
