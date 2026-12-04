"""Basic Query Replay CLI scenarios: happy path, metadata, compile errors."""

import json
import unittest

from helpers import (
    TABLE_T1,
    assert_local_compile_ok,
    assert_local_plan_ok,
    assert_local_sql_compile_error,
    assert_yt_ok,
    assert_yt_sql_compile_error,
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
    def test_local_happy_path(self):
        assert_local_compile_ok(self, HAPPY_PATH)

    def test_yt_happy_path(self):
        assert_yt_ok(self, HAPPY_PATH, '--log-level', 'ERROR')

    def test_local_static_table_metadata(self):
        assert_local_plan_ok(self, ROW_TABLE_METADATA_QUERY)

    def test_yt_static_table_metadata(self):
        assert_yt_ok(self, ROW_TABLE_METADATA_QUERY, '--log-level', 'ERROR')

    def test_local_compile_error_is_reported(self):
        assert_local_sql_compile_error(self, BROKEN_SQL)

    def test_yt_compile_error_is_reported(self):
        assert_yt_sql_compile_error(self, BROKEN_SQL, '--log-level', 'ERROR')
