import json
import unittest

from replay_ut_lib import (
    GUC_MARKER_USER,
    GUC_SETTINGS,
    LOCAL_BINARY,
    YT_BINARY,
    assert_guc_imported,
    assert_legacy_retry,
    assert_local_compile_ok,
    assert_local_plan_ok,
    assert_yt_ok,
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

METADATA_CANARY = {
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


class TestQueryReplaySmoke(unittest.TestCase):
    def test_local_happy_path(self):
        assert_local_compile_ok(self, HAPPY_PATH)

    def test_yt_happy_path(self):
        assert_yt_ok(self, HAPPY_PATH, '--log-level', 'ERROR')

    def test_local_static_table_metadata(self):
        assert_local_plan_ok(self, METADATA_CANARY)

    def test_yt_static_table_metadata(self):
        assert_yt_ok(self, METADATA_CANARY, '--log-level', 'ERROR')

    def test_local_guc_survives_legacy_fallback_retry(self):
        output = assert_local_compile_ok(self, GUC_FALLBACK_RETRY)
        # OptFallback forces NewRBO→legacy retry → StartCompilation twice.
        # Each call must re-import recorded settings (Replay GUC log with marker).
        guc_lines = [line for line in output.splitlines() if 'Replay GUC:' in line]
        self.assertGreaterEqual(len(guc_lines), 2, output)
        for line in guc_lines:
            self.assertIn(GUC_MARKER_USER, line, output)

    def test_yt_guc_survives_legacy_fallback_retry(self):
        result = run_replay(YT_BINARY, GUC_FALLBACK_RETRY, '--log-level', 'TRACE')
        self.assertEqual(result.returncode, 0, result.stdout)
        retry_output = assert_legacy_retry(
            self, result.stdout, 'Forced fallback to legacy optimizer'
        )
        self.assertIn('unspecified', retry_output.splitlines(), result.stdout)
        # Marker must appear on the rebuilt host after the retry, not only on the first attempt.
        assert_guc_imported(
            self, result.stdout, after='Forced fallback to legacy optimizer'
        )

    def test_local_compile_error_is_reported(self):
        result = run_replay(LOCAL_BINARY, BROKEN_SQL)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('Failed queries: 1', result.stdout.splitlines(), result.stdout)
        self.assertIn('Successful queries: 0', result.stdout.splitlines(), result.stdout)

    def test_yt_compile_error_is_reported(self):
        result = run_replay(YT_BINARY, BROKEN_SQL, '--log-level', 'ERROR')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('compile_error', result.stdout.splitlines(), result.stdout)
