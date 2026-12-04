"""NewRBO→legacy optimizer retry: forced pragma, row-table, and DML/SELECT evidence."""

import json
import unittest

from helpers import (
    TABLE_T1,
    YT_BINARY,
    assert_legacy_retry,
    assert_local_compile_ok,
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
            **table_meta(ROW_TABLE_METADATA),
        },
    ),
)

DML_LEGACY_FALLBACK = {
    'query_id': 'dml-legacy-fallback',
    'query_text': (
        "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
        'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);'
    ),
    **table_meta(TABLE_T1),
}

SELECT_LEGACY_FALLBACK = {
    'query_id': 'select-legacy-fallback',
    'query_text': (
        "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
        'SELECT id, val FROM `/Root/t1` WHERE id = 1u;'
    ),
    **table_meta(TABLE_T1),
}


class TestQueryReplayFallback(unittest.TestCase):
    def test_local_replay_retries_with_legacy_optimizer(self):
        for _, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                assert_local_compile_ok(self, query)

    def test_yt_replay_retries_with_legacy_optimizer(self):
        for expected_error, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                result = run_replay(YT_BINARY, query, '--log-level', 'TRACE')
                self.assertEqual(
                    result.returncode, 0,
                    fail_msg(
                        query['query_id'],
                        f'yt replay exit code {result.returncode}, expected 0',
                        result.stdout,
                    ),
                )
                retry_output = assert_legacy_retry(
                    self, result.stdout, expected_error, query=query
                )
                self.assertIn(
                    'unspecified', retry_output.splitlines(),
                    fail_msg(
                        query['query_id'],
                        'expected YT fail_reason "unspecified" after legacy retry',
                        result.stdout,
                    ),
                )

    def test_yt_dml_legacy_fallback_retries(self):
        result = run_replay(YT_BINARY, DML_LEGACY_FALLBACK, '--log-level', 'TRACE')
        self.assertEqual(
            result.returncode, 0,
            fail_msg(
                DML_LEGACY_FALLBACK['query_id'],
                f'yt replay exit code {result.returncode}, expected 0',
                result.stdout,
            ),
        )
        retry_output = assert_legacy_retry(
            self,
            result.stdout,
            'Forced fallback to legacy optimizer',
            query=DML_LEGACY_FALLBACK,
        )
        self.assertIn(
            'unspecified', retry_output.splitlines(),
            fail_msg(
                DML_LEGACY_FALLBACK['query_id'],
                'expected YT fail_reason "unspecified" after legacy retry',
                result.stdout,
            ),
        )

    def test_yt_select_legacy_fallback_retries(self):
        result = run_replay(YT_BINARY, SELECT_LEGACY_FALLBACK, '--log-level', 'TRACE')
        self.assertEqual(
            result.returncode, 0,
            fail_msg(
                SELECT_LEGACY_FALLBACK['query_id'],
                f'yt replay exit code {result.returncode}, expected 0',
                result.stdout,
            ),
        )
        retry_output = assert_legacy_retry(
            self,
            result.stdout,
            'Forced fallback to legacy optimizer',
            query=SELECT_LEGACY_FALLBACK,
        )
        self.assertIn(
            'unspecified', retry_output.splitlines(),
            fail_msg(
                SELECT_LEGACY_FALLBACK['query_id'],
                'expected YT fail_reason "unspecified" after legacy retry',
                result.stdout,
            ),
        )

    def test_local_dml_legacy_fallback_compiles(self):
        assert_local_compile_ok(self, DML_LEGACY_FALLBACK)
