"""YT --udf-file load failure: fail_reason and exit code."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from helpers import YT_BINARY, assert_yt_ok, run_replay

MISSING_UDF = ('--udf-file', '/nonexistent/libunicode_udf.so')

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


def _msg(query, output):
    return f'{query["query_id"]}\n{output}'


def _run_yt(query, *udf_args):
    return run_replay(YT_BINARY, query, '--log-level', 'ERROR', *udf_args)


class TestQueryReplayUdfLoad:
    @pytest.mark.parametrize('name,args', [('HLL', ''), ('CMS', ', 256, 8'), ('EWH', ', 2, 0, 10')])
    def test_statistics_internal(self, name, args):
        # The aggregation factory emitted by the statistics service for ANALYZE.
        sql = f'''
            $factory = AggregationFactory(
                "UDAF",
                ($item, $parent) -> {{ return Udf(StatisticsInternal::{name}Create, $parent as Depends)($item{args}) }},
                ($state, $item, $parent) -> {{ return Udf(StatisticsInternal::{name}AddValue, $parent as Depends)($state, $item) }},
                StatisticsInternal::{name}Merge,
                StatisticsInternal::{name}Finalize,
                StatisticsInternal::{name}Serialize,
                StatisticsInternal::{name}Deserialize
            );
            SELECT AGGREGATE_BY(key, $factory) FROM AS_TABLE([<|key: 1|>, <|key: 2|>]);
        '''
        assert_yt_ok({'query_id': f'collect-{name}', 'query_text': sql, 'query_type': 'QUERY_TYPE_SQL_SCAN'})

    def test_statistics_internal_unknown_function(self):
        result = _run_yt({'query_id': 'unknown-stat', 'query_text': 'SELECT StatisticsInternal::NoSuchFunction();'})
        assert 'compile_error' in result.stdout.splitlines(), result.stdout
        assert 'Module StatisticsInternal is not registered' not in result.stdout, result.stdout

    def test_missing_udf_query_stays_compile_error(self):
        result = _run_yt(MISSING_UDF_QUERY, *MISSING_UDF)
        output = result.stdout
        assert result.returncode != 0, _msg(MISSING_UDF_QUERY, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(MISSING_UDF_QUERY, output)
        assert 'Failed to find UDF function' in output, _msg(MISSING_UDF_QUERY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(
            MISSING_UDF_QUERY, output,
        )

    def test_builtin_module_miss_stays_compile_error(self):
        result = _run_yt(MATH_NOSUCH, *MISSING_UDF)
        output = result.stdout
        assert result.returncode != 0, _msg(MATH_NOSUCH, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(MATH_NOSUCH, output)
        assert 'Failed to find UDF function' in output, _msg(MATH_NOSUCH, output)

    def test_unrelated_compile_error_stays_compile_error(self):
        result = _run_yt(BROKEN_SQL, *MISSING_UDF)
        output = result.stdout
        assert result.returncode != 0, _msg(BROKEN_SQL, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(BROKEN_SQL, output)
        assert 'One or more --udf-file failed to load' in output, _msg(BROKEN_SQL, output)

    def test_happy_query_still_exits_nonzero_on_udf_load_fail(self):
        result = _run_yt(HAPPY, *MISSING_UDF)
        output = result.stdout
        assert result.returncode != 0, _msg(HAPPY, output)
        lines = output.splitlines()
        assert 'unspecified' in lines, _msg(HAPPY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)

    def test_invalid_so_hits_load_exception_and_exits_nonzero(self):
        with tempfile.TemporaryDirectory() as workdir:
            bad_so = Path(workdir) / 'broken.so'
            bad_so.write_bytes(b'not a shared object')
            result = _run_yt(HAPPY, '--udf-file', str(bad_so))
            output = result.stdout
            assert result.returncode != 0, _msg(HAPPY, output)
            assert 'Failed to load UDF' in output, _msg(HAPPY, output)
            assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)
            assert 'unspecified' in output.splitlines(), _msg(HAPPY, output)
