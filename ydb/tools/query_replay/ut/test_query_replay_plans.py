"""Recorded vs recomputed plan: match and deliberate mismatch.

Known-FP xfails from main (#61713) are omitted: on stable-26-3-1 their
plan-compare shape differs (XPASS / different ExtraWriting text).
"""

import json

import pytest

from helpers import (
    KINDS,
    LOCAL_BINARY,
    PLAN_MISMATCH_MARKER,
    TABLE_T1,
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


class TestQueryReplayPlans:
    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('query', MATCHING_PLANS, ids=lambda q: q['query_id'])
    def test_matching_plans(self, query, kind):
        assert_plan_ok(kind, query)

    @pytest.mark.parametrize('kind', KINDS)
    def test_deliberate_plan_mismatch_is_detected(self, kind):
        if kind == 'local':
            result = run_replay(LOCAL_BINARY, DELIBERATE_PLAN_MISMATCH)
        else:
            result = run_replay(YT_BINARY, DELIBERATE_PLAN_MISMATCH, '--log-level', 'ERROR')
        assert result.returncode == 0, result.stdout
        assert PLAN_MISMATCH_MARKER in result.stdout, result.stdout
        if kind == 'yt':
            lines = result.stdout.splitlines()
            assert 'unspecified' not in lines, result.stdout
            assert 'read_types_mismatch' in lines, result.stdout
