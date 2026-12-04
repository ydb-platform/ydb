"""NewRBO→legacy optimizer retry evidence (local + YT) and GUC re-import on retry."""

import json
import unittest

import pytest

from helpers import (
    DUMP_GUC_ENV,
    GUC_SETTINGS,
    KINDS,
    TABLE_T1,
    assert_guc_on_retry_dump,
    assert_no_guc_dump,
    assert_retry_ok,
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
    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize(
        'fallback_marker,query',
        REPLAY_CASES,
        ids=[query['query_id'] for _, query in REPLAY_CASES],
    )
    def test_replay_retries_with_legacy_optimizer(self, fallback_marker, query, kind):
        assert_retry_ok(self, kind, query, fallback_marker)

    @pytest.mark.parametrize('kind', KINDS)
    def test_guc_survives_legacy_fallback_retry(self, kind):
        env = DUMP_GUC_ENV if kind == 'yt' else None
        output = assert_retry_ok(self, kind, GUC_FALLBACK_RETRY, FORCED_FALLBACK, env=env)
        assert_guc_on_retry_dump(self, output, GUC_FALLBACK_RETRY)

    @pytest.mark.parametrize('kind', KINDS)
    def test_guc_dump_off_by_default(self, kind):
        assert_no_guc_dump(self, kind, GUC_FALLBACK_RETRY)
