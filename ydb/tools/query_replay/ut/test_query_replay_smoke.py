import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import yatest.common


LOCAL_BINARY = 'ydb/tools/query_replay/ydb_query_replay'
YT_BINARY = 'ydb/tools/query_replay_yt/query_replay_yt'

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

# GUC payload as produced by TGUCSettings::ExportToJson and re-imported on every
# StartCompilation (including NewRBO→legacy retry). Keeps session settings attached
# to the offline fixture so host rebuild cannot silently drop them.
GUC_SETTINGS = {
    'guc_settings': {
        'settings': {
            'ydb_database': 'Root',
            'ydb_user': 'qr_smoke',
        },
        'session_settings': {
            'ydb_database': 'Root',
            'ydb_user': 'qr_smoke',
        },
        'rollback_settings': {
            'ydb_database': 'Root',
            'ydb_user': 'qr_smoke',
        },
    },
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
    'table_meta_serialization_type': 2,  # EMetaSerializationType::Json
    'table_metadata': [json.dumps(ROW_TABLE_METADATA)],
}

# Forced NewRBO→legacy retry with GUC present in the fixture: compilation must
# still succeed after the host is rebuilt and GUC is re-imported.
GUC_FALLBACK_RETRY = {
    'query_id': 'guc-with-legacy-fallback',
    'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
    **GUC_SETTINGS,
}

BROKEN_SQL = {
    'query_id': 'broken-sql',
    'query_text': 'SELECT FROM;',
}


def run_replay(binary, query, *options, timeout=30):
    replay_details = {
        'query_type': 'QUERY_TYPE_SQL_DML',
        'query_cluster': 'local',
        'query_database': '/Root',
        'query_plan': json.dumps({'tables': []}),
        'table_metadata': json.dumps([]),
        **query,
    }
    with tempfile.TemporaryDirectory() as workdir:
        query_file = Path(workdir) / 'query.json'
        query_file.write_text(json.dumps(replay_details), encoding='utf-8')
        return subprocess.run(
            [yatest.common.binary_path(binary), '--query', str(query_file), *options],
            cwd=workdir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )


class TestQueryReplaySmoke(unittest.TestCase):
    def assert_local_success(self, query):
        result = run_replay(LOCAL_BINARY, query)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('Successful queries: 1', result.stdout.splitlines(), result.stdout)
        self.assertIn('Failed queries: 0', result.stdout.splitlines(), result.stdout)

    def assert_yt_success(self, query):
        result = run_replay(YT_BINARY, query, '--log-level', 'ERROR')
        # Local --query mode always exits 0; success is printed as fail_reason "unspecified".
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('unspecified', result.stdout.splitlines(), result.stdout)

    def test_local_happy_path(self):
        self.assert_local_success(HAPPY_PATH)

    def test_yt_happy_path(self):
        self.assert_yt_success(HAPPY_PATH)

    def test_local_static_table_metadata(self):
        self.assert_local_success(METADATA_CANARY)

    def test_yt_static_table_metadata(self):
        self.assert_yt_success(METADATA_CANARY)

    def test_local_guc_survives_legacy_fallback_retry(self):
        self.assert_local_success(GUC_FALLBACK_RETRY)

    def test_yt_guc_survives_legacy_fallback_retry(self):
        result = run_replay(YT_BINARY, GUC_FALLBACK_RETRY, '--log-level', 'TRACE')
        self.assertEqual(result.returncode, 0, result.stdout)
        _, compile_error, retry_output = result.stdout.partition('Forced fallback to legacy optimizer')
        self.assertTrue(compile_error, result.stdout)
        self.assertIn('YqlTransformer:', retry_output, result.stdout)
        self.assertIn('unspecified', retry_output.splitlines(), result.stdout)

    def test_local_compile_error_is_reported(self):
        result = run_replay(LOCAL_BINARY, BROKEN_SQL)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('Failed queries: 1', result.stdout.splitlines(), result.stdout)
        self.assertIn('Successful queries: 0', result.stdout.splitlines(), result.stdout)

    def test_yt_compile_error_is_reported(self):
        result = run_replay(YT_BINARY, BROKEN_SQL, '--log-level', 'ERROR')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('compile_error', result.stdout.splitlines(), result.stdout)
