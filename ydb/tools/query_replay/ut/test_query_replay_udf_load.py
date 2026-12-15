"""YT --udf-file load failure: fail_reason and exit code."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from helpers import YT_BINARY, run_replay

# Basename must look like a real UDF so GuessUdfModuleFromPath → Unicode.
MISSING_UNICODE = ('--udf-file', '/nonexistent/libunicode_udf.so')
# Guess → Math, but Math is statically linked — must stay compile_error.
MISSING_MATH = ('--udf-file', '/nonexistent/libmath_udf.so')

MISSING_UDF_QUERY = {
    'query_id': 'missing-unicode-udf',
    'query_text': 'SELECT Unicode::IsUtf("x");',
}

MATH_NOSUCH = {
    'query_id': 'math-nosuch-with-bad-udf',
    'query_text': 'SELECT Math::NoSuchFunction();',
}

BROKEN_SQL = {
    'query_id': 'broken-sql-with-bad-udf',
    'query_text': 'SELECT FROM;',
}

HAPPY = {
    'query_id': 'happy-with-bad-udf',
    'query_text': 'SELECT 1;',
}

_PLAIN_SO_CANDIDATES = (
    '/lib/x86_64-linux-gnu/libc.so.6',
    '/lib64/libc.so.6',
    '/usr/lib/x86_64-linux-gnu/libc.so.6',
)


def _msg(query, output):
    return f'{query["query_id"]}\n{output}'


def _run_yt(query, *udf_args):
    return run_replay(YT_BINARY, query, '--log-level', 'ERROR', *udf_args)


def _first_existing_plain_so():
    for path in _PLAIN_SO_CANDIDATES:
        if Path(path).is_file():
            return path
    return None


class TestQueryReplayUdfLoad:
    def test_missing_udf_query_is_udf_load_failed(self):
        result = _run_yt(MISSING_UDF_QUERY, *MISSING_UNICODE)
        output = result.stdout
        assert result.returncode != 0, _msg(MISSING_UDF_QUERY, output)
        lines = output.splitlines()
        assert 'udf_load_failed' in lines, _msg(MISSING_UDF_QUERY, output)
        assert 'compile_error' not in lines, _msg(MISSING_UDF_QUERY, output)
        assert 'Failed to find UDF function' in output, _msg(MISSING_UDF_QUERY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(
            MISSING_UDF_QUERY, output,
        )

    def test_builtin_module_miss_stays_compile_error(self):
        # Failed Unicode load must not relabel Math::… misses.
        result = _run_yt(MATH_NOSUCH, *MISSING_UNICODE)
        output = result.stdout
        assert result.returncode != 0, _msg(MATH_NOSUCH, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(MATH_NOSUCH, output)
        assert 'udf_load_failed' not in lines, _msg(MATH_NOSUCH, output)
        assert 'Failed to find UDF function' in output, _msg(MATH_NOSUCH, output)

    def test_failed_math_file_does_not_relabel_static_math(self):
        # GuessUdfModuleFromPath(libmath_udf.so) → Math, but Math is already registered.
        result = _run_yt(MATH_NOSUCH, *MISSING_MATH)
        output = result.stdout
        assert result.returncode != 0, _msg(MATH_NOSUCH, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(MATH_NOSUCH, output)
        assert 'udf_load_failed' not in lines, _msg(MATH_NOSUCH, output)

    def test_unrelated_compile_error_stays_compile_error(self):
        result = _run_yt(BROKEN_SQL, *MISSING_UNICODE)
        output = result.stdout
        assert result.returncode != 0, _msg(BROKEN_SQL, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(BROKEN_SQL, output)
        assert 'udf_load_failed' not in lines, _msg(BROKEN_SQL, output)
        assert 'One or more --udf-file failed to load' in output, _msg(BROKEN_SQL, output)

    def test_happy_query_still_exits_nonzero_on_udf_load_fail(self):
        result = _run_yt(HAPPY, *MISSING_UNICODE)
        output = result.stdout
        assert result.returncode != 0, _msg(HAPPY, output)
        lines = output.splitlines()
        assert 'unspecified' in lines, _msg(HAPPY, output)
        assert 'udf_load_failed' not in lines, _msg(HAPPY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)

    def test_invalid_so_hits_load_exception_and_exits_nonzero(self):
        with tempfile.TemporaryDirectory() as workdir:
            bad_so = Path(workdir) / 'libunicode_udf.so'
            # Existing non-ELF file → LoadUdfs/dlopen throws (not file-not-found).
            bad_so.write_bytes(b'not a shared object')
            result = _run_yt(HAPPY, '--udf-file', str(bad_so))
            output = result.stdout
            assert result.returncode != 0, _msg(HAPPY, output)
            assert 'Failed to load UDF' in output, _msg(HAPPY, output)
            assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)
            assert 'unspecified' in output.splitlines(), _msg(HAPPY, output)

    def test_plain_so_without_udf_abi_exits_nonzero(self):
        plain = _first_existing_plain_so()
        if plain is None:
            pytest.skip('no plain system .so available')
        with tempfile.TemporaryDirectory() as workdir:
            # Keep basename guessable; contents are a non-UDF ELF (no AbiVersion).
            linked = Path(workdir) / 'libunicode_udf.so'
            linked.write_bytes(Path(plain).read_bytes())
            result = _run_yt(HAPPY, '--udf-file', str(linked))
            output = result.stdout
            assert result.returncode != 0, _msg(HAPPY, output)
            assert 'no UDF modules registered' in output, _msg(HAPPY, output)
            assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)
