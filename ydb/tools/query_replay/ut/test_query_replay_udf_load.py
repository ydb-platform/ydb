"""YT --udf-file load failure: fail_reason and exit code."""

from __future__ import annotations

from helpers import YT_BINARY, run_replay

# Path that never exists → Start() sets UdfLoadFailed without needing a real .so.
MISSING_UDF = ('--udf-file', '/nonexistent/qr_ut_missing_unicode_udf.so')

MISSING_UDF_QUERY = {
    'query_id': 'missing-unicode-udf',
    'query_text': 'SELECT Unicode::IsUtf("x");',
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


def _run_yt_with_missing_udf(query):
    return run_replay(YT_BINARY, query, '--log-level', 'ERROR', *MISSING_UDF)


class TestQueryReplayUdfLoad:
    def test_missing_udf_query_is_udf_load_failed(self):
        result = _run_yt_with_missing_udf(MISSING_UDF_QUERY)
        output = result.stdout
        assert result.returncode != 0, _msg(MISSING_UDF_QUERY, output)
        lines = output.splitlines()
        assert 'udf_load_failed' in lines, _msg(MISSING_UDF_QUERY, output)
        assert 'compile_error' not in lines, _msg(MISSING_UDF_QUERY, output)
        assert 'Failed to find UDF function' in output, _msg(MISSING_UDF_QUERY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(
            MISSING_UDF_QUERY, output,
        )

    def test_unrelated_compile_error_stays_compile_error(self):
        result = _run_yt_with_missing_udf(BROKEN_SQL)
        output = result.stdout
        assert result.returncode != 0, _msg(BROKEN_SQL, output)
        lines = output.splitlines()
        assert 'compile_error' in lines, _msg(BROKEN_SQL, output)
        assert 'udf_load_failed' not in lines, _msg(BROKEN_SQL, output)
        assert 'One or more --udf-file failed to load' in output, _msg(BROKEN_SQL, output)

    def test_happy_query_still_exits_nonzero_on_udf_load_fail(self):
        result = _run_yt_with_missing_udf(HAPPY)
        output = result.stdout
        assert result.returncode != 0, _msg(HAPPY, output)
        lines = output.splitlines()
        assert 'unspecified' in lines, _msg(HAPPY, output)
        assert 'udf_load_failed' not in lines, _msg(HAPPY, output)
        assert 'One or more --udf-file failed to load' in output, _msg(HAPPY, output)
