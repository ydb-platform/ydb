"""Basic Query Replay CLI scenarios: happy path, metadata, compile errors."""

import json
import unittest

import pytest

from helpers import (
    KINDS,
    TABLE_T1,
    assert_compile_ok,
    assert_plan_ok,
    assert_sql_compile_error,
    table_meta,
)


HAPPY_PATH = {
    'query_id': 'happy-select-1',
    'query_text': 'SELECT 1;',
}

ROW_TABLE_METADATA_QUERY = {
    'query_id': 'metadata-row-table',
    'query_text': 'SELECT id FROM `/Root/t1`;',
    'query_plan': json.dumps({
        'tables': [{'name': '/Root/t1', 'reads': [{'type': 'FullScan', 'columns': ['id']}]}],
    }),
    **table_meta(TABLE_T1),
}

BROKEN_SQL = {
    'query_id': 'broken-sql',
    'query_text': 'SELECT FROM;',
}


class TestQueryReplayBasic(unittest.TestCase):
    @pytest.mark.parametrize('kind', KINDS)
    def test_happy_path(self, kind):
        assert_compile_ok(self, kind, HAPPY_PATH)

    @pytest.mark.parametrize('kind', KINDS)
    def test_static_table_metadata(self, kind):
        assert_plan_ok(self, kind, ROW_TABLE_METADATA_QUERY)

    @pytest.mark.parametrize('kind', KINDS)
    def test_compile_error_is_reported(self, kind):
        assert_sql_compile_error(self, kind, BROKEN_SQL)
