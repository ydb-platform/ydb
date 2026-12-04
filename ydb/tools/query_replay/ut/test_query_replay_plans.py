"""
Compare the recorded plan against stats recomputed by the compiler.

Matching fixtures must pass without `Found plan mismatch`.
A separate case checks that a deliberate mismatch is detected
(local Success stays true — assert on the diagnostic).
"""

import json
import unittest

from helpers import (
    LOCAL_BINARY,
    PLAN_MISMATCH_MARKER,
    TABLE_T1,
    YT_BINARY,
    assert_local_plan_ok,
    assert_yt_ok,
    fail_msg,
    run_replay,
    table_meta,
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
)

# PK lookup compiled as Lookup, but recorded plan claims FullScan → mismatch.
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


class TestQueryReplayPlans(unittest.TestCase):
    def test_local_matching_plans(self):
        for query in MATCHING_PLANS:
            with self.subTest(query_id=query['query_id']):
                assert_local_plan_ok(self, query)

    def test_yt_matching_plans(self):
        for query in MATCHING_PLANS:
            with self.subTest(query_id=query['query_id']):
                assert_yt_ok(self, query, '--log-level', 'ERROR')

    def test_local_deliberate_plan_mismatch_is_detected(self):
        label = DELIBERATE_PLAN_MISMATCH['query_id']
        result = run_replay(LOCAL_BINARY, DELIBERATE_PLAN_MISMATCH)
        # Local CLI still exits 0 / Successful queries: 1 on mismatch — detect via diagnostic.
        self.assertEqual(
            result.returncode, 0,
            fail_msg(label, f'local replay exit code {result.returncode}, expected 0', result.stdout),
        )
        self.assertIn(
            PLAN_MISMATCH_MARKER, result.stdout,
            fail_msg(
                label,
                f'expected deliberate mismatch diagnostic {PLAN_MISMATCH_MARKER!r}',
                result.stdout,
            ),
        )

    def test_yt_deliberate_plan_mismatch_is_detected(self):
        label = DELIBERATE_PLAN_MISMATCH['query_id']
        result = run_replay(YT_BINARY, DELIBERATE_PLAN_MISMATCH, '--log-level', 'ERROR')
        self.assertEqual(
            result.returncode, 0,
            fail_msg(label, f'yt replay exit code {result.returncode}, expected 0', result.stdout),
        )
        self.assertIn(
            PLAN_MISMATCH_MARKER, result.stdout,
            fail_msg(
                label,
                f'expected deliberate mismatch diagnostic {PLAN_MISMATCH_MARKER!r}',
                result.stdout,
            ),
        )
        self.assertNotIn(
            'unspecified', result.stdout.splitlines(),
            fail_msg(label, 'deliberate mismatch must not report YT success "unspecified"', result.stdout),
        )
        self.assertIn(
            'read_types_mismatch', result.stdout.splitlines(),
            fail_msg(label, 'expected YT fail_reason "read_types_mismatch"', result.stdout),
        )
