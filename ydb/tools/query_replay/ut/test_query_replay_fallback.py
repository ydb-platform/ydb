"""NewRBO→legacy optimizer retry evidence (local + YT) and GUC re-import on retry."""

import json
import unittest

from helpers import (
    DUMP_GUC_ENV,
    GUC_SETTINGS,
    TABLE_T1,
    assert_guc_on_retry_dump,
    assert_local_retry_ok,
    assert_yt_legacy_retry_ok,
    table_meta,
)


FORCED_FALLBACK = 'Forced fallback to legacy optimizer'
ROW_TABLE_FALLBACK = 'Fallback due to row table flag'

REPLAY_CASES = (
    (
        FORCED_FALLBACK,
        {
            'query_id': 'force-legacy-fallback',
            'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
        },
    ),
    (
        ROW_TABLE_FALLBACK,
        {
            'query_id': 'row-table-fallback',
            'query_text': 'SELECT id FROM `/Root/t1`;',
            'query_plan': json.dumps({
                'tables': [{'name': '/Root/t1', 'reads': [{'type': 'FullScan', 'columns': ['id']}]}],
            }),
            **table_meta(TABLE_T1),
        },
    ),
    (
        FORCED_FALLBACK,
        {
            'query_id': 'dml-legacy-fallback',
            'query_text': (
                "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
                'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);'
            ),
            **table_meta(TABLE_T1),
        },
    ),
    (
        FORCED_FALLBACK,
        {
            'query_id': 'select-legacy-fallback',
            'query_text': (
                "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
                'SELECT id, val FROM `/Root/t1` WHERE id = 1u;'
            ),
            **table_meta(TABLE_T1),
        },
    ),
)

GUC_FALLBACK_RETRY = {
    'query_id': 'guc-with-legacy-fallback',
    'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
    **GUC_SETTINGS,
}


class TestQueryReplayFallback(unittest.TestCase):
    def test_local_replay_retries_with_legacy_optimizer(self):
        for _, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                assert_local_retry_ok(self, query)

    def test_yt_replay_retries_with_legacy_optimizer(self):
        for fallback_marker, query in REPLAY_CASES:
            with self.subTest(query_id=query['query_id']):
                assert_yt_legacy_retry_ok(self, query, fallback_marker)

    def test_local_guc_survives_legacy_fallback_retry(self):
        output = assert_local_retry_ok(self, GUC_FALLBACK_RETRY)
        assert_guc_on_retry_dump(self, output, GUC_FALLBACK_RETRY)

    def test_yt_guc_survives_legacy_fallback_retry(self):
        output, _ = assert_yt_legacy_retry_ok(
            self, GUC_FALLBACK_RETRY, FORCED_FALLBACK, env=DUMP_GUC_ENV
        )
        assert_guc_on_retry_dump(self, output, GUC_FALLBACK_RETRY)
