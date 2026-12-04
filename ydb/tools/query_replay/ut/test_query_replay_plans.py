"""
Compare the recorded plan against stats recomputed by the compiler.

Matching fixtures must pass without `Found plan mismatch`.
Deliberate mismatch is detected via diagnostic (local Success stays true).
Known tooling false-positives are the same check, marked xfail until fixed.
"""

import json
import unittest

import pytest

from helpers import (
    INDEX_IMPL,
    KINDS,
    LOCAL_BINARY,
    PLAN_MISMATCH_MARKER,
    TABLE_T1,
    TABLE_T1_INDEXED,
    YT_BINARY,
    assert_plan_ok,
    run_replay,
    table_meta,
    table_meta_encoded_proto,
)


MATCHING_PLANS = (
    {
        'query_id': 'plan-fullscan',
        'query_text': 'SELECT id, val FROM `/Root/t1`;',
        'query_plan': json.dumps({
            'tables': [{
                'name': '/Root/t1',
                'reads': [{'type': 'FullScan', 'columns': ['id', 'val']}],
            }],
        }),
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'plan-lookup',
        'query_text': 'SELECT id, val FROM `/Root/t1` WHERE id = 1u;',
        'query_plan': json.dumps({
            'tables': [{
                'name': '/Root/t1',
                'reads': [{'type': 'Lookup', 'columns': ['id', 'val']}],
            }],
        }),
        **table_meta(TABLE_T1),
    },
    {
        # Non-key write columns only (PK columns are stripped in ExtractTableStats).
        'query_id': 'plan-upsert-write',
        'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
        'query_plan': json.dumps({
            'tables': [{
                'name': '/Root/t1',
                'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
            }],
        }),
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'plan-delete-erase',
        'query_text': 'DELETE FROM `/Root/t1` WHERE id = 1u;',
        'query_plan': json.dumps({
            'tables': [{
                'name': '/Root/t1',
                'writes': [{'type': 'MultiErase', 'columns': []}],
            }],
        }),
        **table_meta(TABLE_T1),
    },
    {
        # Same FullScan plan via EncodedProto (production capture encoding).
        'query_id': 'plan-fullscan-encoded-proto',
        'query_text': 'SELECT id, val FROM `/Root/t1`;',
        'query_plan': json.dumps({
            'tables': [{
                'name': '/Root/t1',
                'reads': [{'type': 'FullScan', 'columns': ['id', 'val']}],
            }],
        }),
        **table_meta_encoded_proto(TABLE_T1),
    },
)

DELIBERATE_PLAN_MISMATCH = {
    'query_id': 'plan-deliberate-mismatch',
    'query_text': 'SELECT id, val FROM `/Root/t1` WHERE id = 1u;',
    'query_plan': json.dumps({
        'tables': [{
            'name': '/Root/t1',
            'reads': [{'type': 'FullScan', 'columns': ['id', 'val']}],
        }],
    }),
    **table_meta(TABLE_T1),
}


def _xfail(query, ticket, *, id):
    return pytest.param(query, marks=pytest.mark.xfail(reason=ticket, strict=True), id=id)


# Same assert_plan_ok as MATCHING_PLANS; xfail until QR compare normalizes these shapes.
KNOWN_FALSE_POSITIVE_PLANS = (
    # Historical INSERT RETURNING lists the data column; current often keeps only PK → [].
    _xfail(
        {
            'query_id': 'plan-insert-returning',
            'query_text': 'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u) RETURNING id;',
            'query_plan': json.dumps({
                'tables': [{
                    'name': '/Root/t1',
                    'writes': [{'type': 'MultiInsert', 'columns': ['val']}],
                }],
            }),
            **table_meta(TABLE_T1),
        },
        'YDBBUGS-1318',
        id='insert-returning',
    ),
    # Historical UPDATE uses schema column names; current often emits new/old (+ UpdateIndexes).
    _xfail(
        {
            'query_id': 'plan-update-indexes',
            'query_text': 'UPDATE `/Root/t1` SET val = 3u WHERE id = 1u;',
            'query_plan': json.dumps({
                'tables': [{
                    'name': '/Root/t1',
                    'reads': [{'type': 'Lookup', 'columns': ['id', 'val']}],
                    'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
                }],
            }),
            **table_meta(TABLE_T1_INDEXED),
        },
        'YDBBUGS-1275',
        id='update-indexes',
    ),
    # Old plan has no index write ops; new may add writes on indexImplTable.
    _xfail(
        {
            'query_id': 'plan-extra-writing-new-index',
            'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
            'query_plan': json.dumps({
                'tables': [
                    {
                        'name': '/Root/t1',
                        'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
                    },
                    {
                        'name': INDEX_IMPL,
                        'writes': [],
                    },
                ],
            }),
            **table_meta(TABLE_T1_INDEXED),
        },
        'YDBBUGS-1316',
        id='extra-writing-new-index',
    ),
    # Old plan still lists a separate index write; new may fold it away / shrink writes.
    _xfail(
        {
            'query_id': 'plan-extra-writing-old-index',
            'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
            'query_plan': json.dumps({
                'tables': [
                    {
                        'name': '/Root/t1',
                        'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
                    },
                    {
                        'name': INDEX_IMPL,
                        'writes': [{'type': 'MultiUpsert', 'columns': []}],
                    },
                ],
            }),
            **table_meta(TABLE_T1_INDEXED),
        },
        'YDBBUGS-1317',
        id='extra-writing-old-index',
    ),
)


class TestQueryReplayPlans(unittest.TestCase):
    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('query', MATCHING_PLANS, ids=lambda q: q['query_id'])
    def test_matching_plans(self, query, kind):
        assert_plan_ok(self, kind, query)

    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('query', KNOWN_FALSE_POSITIVE_PLANS)
    def test_matching_plans_known_false_positives(self, query, kind):
        assert_plan_ok(self, kind, query)

    @pytest.mark.parametrize('kind', KINDS)
    def test_deliberate_plan_mismatch_is_detected(self, kind):
        if kind == 'local':
            result = run_replay(LOCAL_BINARY, DELIBERATE_PLAN_MISMATCH)
        else:
            result = run_replay(YT_BINARY, DELIBERATE_PLAN_MISMATCH, '--log-level', 'ERROR')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn(PLAN_MISMATCH_MARKER, result.stdout, result.stdout)
        if kind == 'yt':
            self.assertNotIn('unspecified', result.stdout.splitlines(), result.stdout)
            self.assertIn('read_types_mismatch', result.stdout.splitlines(), result.stdout)
