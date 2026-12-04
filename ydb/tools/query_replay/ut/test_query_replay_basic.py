"""Basic Query Replay CLI scenarios: happy path and compile errors."""

import pytest

from helpers import (
    KINDS,
    assert_compile_ok,
    assert_sql_compile_error,
)


HAPPY_PATH = {
    'query_id': 'happy-select-1',
    'query_text': 'SELECT 1;',
}

# Missing query_id must still compile (dump must not force GetStringSafe on the id).
HAPPY_PATH_NO_QUERY_ID = {
    'query_text': 'SELECT 1;',
}

BROKEN_SQL = {
    'query_id': 'broken-sql',
    'query_text': 'SELECT FROM;',
}


class TestQueryReplayBasic:
    @pytest.mark.parametrize('kind', KINDS)
    def test_happy_path(self, kind):
        assert_compile_ok(kind, HAPPY_PATH)

    @pytest.mark.parametrize('kind', KINDS)
    def test_happy_path_without_query_id(self, kind):
        assert_compile_ok(kind, HAPPY_PATH_NO_QUERY_ID)

    @pytest.mark.parametrize('kind', KINDS)
    def test_compile_error_is_reported(self, kind):
        assert_sql_compile_error(kind, BROKEN_SQL)
