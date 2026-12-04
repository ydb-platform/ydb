import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import yatest.common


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

REPLAY_CASES = (
    (
        'Forced fallback to legacy optimizer',
        {
            'query_id': 'force-legacy-fallback',
            'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
        },
    ),
    (
        'Fallback due to row table flag',
        {
            'query_id': 'row-table-fallback',
            'query_text': 'SELECT id FROM `/Root/t1`;',
            'query_plan': json.dumps({
                'tables': [{'name': '/Root/t1', 'reads': [{'type': 'FullScan', 'columns': ['id']}]}],
            }),
            'table_meta_serialization_type': 2,  # EMetaSerializationType::Json
            'table_metadata': [json.dumps(ROW_TABLE_METADATA)],
        },
    ),
)


class TestQueryReplayFallback(unittest.TestCase):
    def replay(self, binary, query, *options):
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
            result = subprocess.run(
                [yatest.common.binary_path(binary), '--query', str(query_file), *options],
                cwd=workdir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=30,
            )
        self.assertEqual(result.returncode, 0, result.stdout)
        return result.stdout

    def test_local_replay_retries_with_legacy_optimizer(self):
        for _, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                output = self.replay('ydb/tools/query_replay/ydb_query_replay', query)
                self.assertIn('Successful queries: 1', output.splitlines(), output)

    def test_yt_replay_retries_with_legacy_optimizer(self):
        for expected_error, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                output = self.replay('ydb/tools/query_replay_yt/query_replay_yt', query, '--log-level', 'TRACE')
                _, compile_error, retry_output = output.partition(expected_error)
                self.assertTrue(compile_error, output)
                self.assertIn('YqlTransformer:', retry_output, output)
                # Successful replay is printed as "unspecified" by the YT CLI.
                self.assertIn('unspecified', retry_output.splitlines(), output)
