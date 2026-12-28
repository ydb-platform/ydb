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


def _native_block(num_rows, columns):
    # BlockInfo: is_overflows=false, bucket_num=-1, then terminator 0.
    block = b"\x01\x00\x02\xff\xff\xff\xff\x00"
    block += _write_varuint(len(columns))
    block += _write_varuint(num_rows)
    for name, type_name, payload in columns:
        block += _write_string(name) + _write_string(type_name) + payload
    return block


def _native_uint64_block(values, nullable=False):
    type_name = "Nullable(UInt64)" if nullable else "UInt64"
    null_map = bytes(value is None for value in values) if nullable else b""
    data = b"".join(struct.pack("<Q", 0 if value is None else value) for value in values)
    return _native_block(len(values), [("id", type_name, null_map + data)])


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
    block = _native_block(1, [("id", "UInt64", struct.pack("<Q", 1)), ("extra", "UInt64", struct.pack("<Q", 2))])
    result = _run(_parse_program(block, "Uint64?"), expect_error=True)
    assert result.execution_result.exit_code != 0
    diagnostics = (result.std_err or "") + "\n" + (result.execution_result.std_err or "")
    assert "Block column count mismatch" in diagnostics, diagnostics


def test_parse_from_ydb_low_cardinality_null_and_empty_string():
    # Dictionary version 1, UInt8 indexes with additional keys and a dictionary update.
    header = struct.pack("<QQQ", 1, (1 << 9) | (1 << 10), 3)
    # Index 0 is NULL, index 1 is the default non-null string.
    keys = _write_string("") + _write_string("") + _write_string("abc")
    indexes = struct.pack("<Q", 3) + bytes([0, 1, 2])
    block = _native_block(3, [("id", "LowCardinality(Nullable(String))", header + keys + indexes)])
    result = _run(_parse_program(block, "String?", '[Nothing(String?), Just(""), Just("abc")]'))
    assert result.execution_result.exit_code == 0, result.std_err
    assert '"OK"' in result.results, result.results


def test_parse_from_ydb_skips_empty_blocks():
    empty = _native_uint64_block(())
    block = empty + _native_uint64_block((42,)) + empty
    result = _run(_parse_program(block, "Uint64?", "[Just(42ul)]"))
    assert result.execution_result.exit_code == 0, result.std_err
    assert '"OK"' in result.results, result.results


@pytest.mark.parametrize("nullable", [False, True])
def test_parse_from_ydb_rejects_same_width_type_mismatch(nullable):
    type_name = "Nullable(Float64)" if nullable else "Float64"
    payload = (b"\x00" if nullable else b"") + struct.pack("<d", 1.0)
    block = _native_uint64_block((42,)) + _native_block(1, [("id", type_name, payload)])
    result = _run(_parse_program(block, "Uint64?"), expect_error=True)
    assert result.execution_result.exit_code != 0
    diagnostics = (result.std_err or "") + "\n" + (result.execution_result.std_err or "")
    assert "Block column type mismatch" in diagnostics, diagnostics
    assert type_name in diagnostics, diagnostics


def test_parse_from_ydb_timestamp_as_uint64():
    block = _native_uint64_block((1000000,))
    result = _run(_parse_program(block, "Timestamp?", '[Just(Timestamp("1970-01-01T00:00:01Z"))]'))
    assert result.execution_result.exit_code == 0, result.std_err
    assert '"OK"' in result.results, result.results
