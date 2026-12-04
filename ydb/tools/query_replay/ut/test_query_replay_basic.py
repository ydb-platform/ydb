"""Basic offline QR CLI scenarios: happy path, metadata, GUC, compile errors."""

import json
import unittest

from helpers import (
    DUMP_GUC_ENV,
    GUC_SETTINGS,
    YT_BINARY,
    assert_guc_imported_on_retry,
    assert_legacy_retry,
    assert_local_compile_ok,
    assert_local_plan_ok,
    assert_local_sql_compile_error,
    assert_yt_ok,
    assert_yt_sql_compile_error,
    fail_msg,
    run_replay,
    table_meta,
)


ROW_TABLE_METADATA = {
    'DoesExist': True,
    'Cluster': 'local',
    'Name': '/Root/t1',
    'PathId': {'OwnerId': 1, 'TableId': 1},
    'SchemaVersion': 1,
    'Kind': 1,  # EKikimrTableKind::Datashard
    'Columns': [
        {'Name': 'id', 'Id': 1, 'Type': 'Uint64', 'TypeId': 4, 'NotNull': True},
    ],
    'KeyColunmNames': ['id'],
}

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
    **table_meta(ROW_TABLE_METADATA),
}

# Forced NewRBO→legacy retry; recorded GUC must be re-imported on the rebuilt host.
GUC_FALLBACK_RETRY = {
    'query_id': 'guc-with-legacy-fallback',
    'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
    **GUC_SETTINGS,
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

    def test_local_guc_survives_legacy_fallback_retry(self):
        output = assert_local_compile_ok(self, GUC_FALLBACK_RETRY, env=DUMP_GUC_ENV)
        # OptFallback forces NewRBO→legacy retry → StartCompilation twice.
        # Assert the *retry* dump (last Replay GUC body) still has the marker.
        assert_guc_imported_on_retry(self, output, query=GUC_FALLBACK_RETRY)

    def test_yt_guc_survives_legacy_fallback_retry(self):
        result = run_replay(
            YT_BINARY, GUC_FALLBACK_RETRY, '--log-level', 'TRACE', env=DUMP_GUC_ENV
        )
        self.assertEqual(
            result.returncode, 0,
            fail_msg(
                GUC_FALLBACK_RETRY['query_id'],
                f'yt replay exit code {result.returncode}, expected 0',
                result.stdout,
            ),
        )
        retry_output = assert_legacy_retry(
            self,
            result.stdout,
            'Forced fallback to legacy optimizer',
            query=GUC_FALLBACK_RETRY,
        )
        self.assertIn(
            'unspecified', retry_output.splitlines(),
            fail_msg(
                GUC_FALLBACK_RETRY['query_id'],
                'expected YT fail_reason "unspecified" after legacy retry',
                result.stdout,
            ),
        )
        assert_guc_imported_on_retry(
            self,
            result.stdout,
            after='Forced fallback to legacy optimizer',
            query=GUC_FALLBACK_RETRY,
        )

    def test_local_compile_error_is_reported(self):
        assert_local_sql_compile_error(self, BROKEN_SQL)

    def test_yt_compile_error_is_reported(self):
        assert_yt_sql_compile_error(self, BROKEN_SQL, '--log-level', 'ERROR')
