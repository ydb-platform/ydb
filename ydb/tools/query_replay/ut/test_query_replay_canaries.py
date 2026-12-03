"""
PR-check canaries: fixtures that must stay green.

If a PR makes offline query replay start returning compile_error /
plan-mismatch fail_reasons on these shapes, CI fails before nightly QR.

Compile canaries use an empty recorded plan so only compilation is checked.
Plan canaries pin a recorded plan that currently matches the compiler output
and assert the mismatch diagnostic is absent (local Success stays true on mismatch).
"""

import json
import unittest

from replay_ut_lib import (
    EMPTY_PLAN,
    LOCAL_BINARY,
    PLAN_MISMATCH_MARKER,
    TABLE_T1,
    YT_BINARY,
    assert_legacy_retry,
    assert_local_compile_ok,
    assert_local_plan_ok,
    assert_yt_ok,
    run_replay,
    table_meta,
)


# --- compile canaries (empty old plan) ---------------------------------------

COMPILE_CANARIES = (
    {
        'query_id': 'canary-upsert',
        'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'canary-update',
        'query_text': 'UPDATE `/Root/t1` SET val = 3u WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'canary-delete',
        'query_text': 'DELETE FROM `/Root/t1` WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'canary-insert-returning',
        'query_text': 'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u) RETURNING id;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'canary-replace-into',
        'query_text': 'REPLACE INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'canary-pk-lookup',
        'query_text': 'SELECT id, val FROM `/Root/t1` WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        # datetime2 is linked into both binaries; SQL name is still DateTime::…
        'query_id': 'canary-datetime',
        'query_text': 'SELECT DateTime::FromSeconds(1u);',
    },
)


DML_LEGACY_FALLBACK = {
    'query_id': 'canary-dml-legacy-fallback',
    'query_text': (
        "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
        'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);'
    ),
    **table_meta(TABLE_T1),
}

SELECT_LEGACY_FALLBACK = {
    'query_id': 'canary-select-legacy-fallback',
    'query_text': (
        "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; "
        'SELECT id, val FROM `/Root/t1` WHERE id = 1u;'
    ),
    **table_meta(TABLE_T1),
}


# --- plan canaries (recorded plan must match recomputed stats) ---------------

PLAN_CANARIES = (
    {
        'query_id': 'canary-plan-fullscan',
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
        'query_id': 'canary-plan-lookup',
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
        'query_id': 'canary-plan-upsert-write',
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
        'query_id': 'canary-plan-delete-erase',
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
    'query_id': 'canary-plan-deliberate-mismatch',
    'query_text': 'SELECT id, val FROM `/Root/t1` WHERE id = 1u;',
    'query_plan': json.dumps({
        'tables': [{
            'name': '/Root/t1',
            'reads': [{'type': 'FullScan', 'columns': ['id', 'val']}],
        }],
    }),
    **table_meta(TABLE_T1),
}


class TestQueryReplayCompileCanaries(unittest.TestCase):
    def test_local_compile_canaries(self):
        for query in COMPILE_CANARIES:
            with self.subTest(query_id=query['query_id']):
                assert_local_compile_ok(self, query)

    def test_yt_compile_canaries(self):
        for query in COMPILE_CANARIES:
            with self.subTest(query_id=query['query_id']):
                assert_yt_ok(self, query, '--log-level', 'ERROR')


class TestQueryReplayFallbackRetryEvidence(unittest.TestCase):
    def test_yt_dml_legacy_fallback_retries(self):
        result = run_replay(YT_BINARY, DML_LEGACY_FALLBACK, '--log-level', 'TRACE')
        self.assertEqual(result.returncode, 0, result.stdout)
        retry_output = assert_legacy_retry(
            self, result.stdout, 'Forced fallback to legacy optimizer'
        )
        self.assertIn('unspecified', retry_output.splitlines(), result.stdout)

    def test_yt_select_legacy_fallback_retries(self):
        result = run_replay(YT_BINARY, SELECT_LEGACY_FALLBACK, '--log-level', 'TRACE')
        self.assertEqual(result.returncode, 0, result.stdout)
        retry_output = assert_legacy_retry(
            self, result.stdout, 'Forced fallback to legacy optimizer'
        )
        self.assertIn('unspecified', retry_output.splitlines(), result.stdout)

    def test_local_dml_legacy_fallback_compiles(self):
        assert_local_compile_ok(self, DML_LEGACY_FALLBACK)


class TestQueryReplayPlanCanaries(unittest.TestCase):
    def test_local_plan_canaries(self):
        for query in PLAN_CANARIES:
            with self.subTest(query_id=query['query_id']):
                assert_local_plan_ok(self, query)

    def test_yt_plan_canaries(self):
        for query in PLAN_CANARIES:
            with self.subTest(query_id=query['query_id']):
                assert_yt_ok(self, query, '--log-level', 'ERROR')

    def test_local_deliberate_plan_mismatch_is_detected(self):
        result = run_replay(LOCAL_BINARY, DELIBERATE_PLAN_MISMATCH)
        # Local CLI still exits 0 / Successful queries: 1 on mismatch — detect via diagnostic.
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn(PLAN_MISMATCH_MARKER, result.stdout, result.stdout)

    def test_yt_deliberate_plan_mismatch_is_detected(self):
        result = run_replay(YT_BINARY, DELIBERATE_PLAN_MISMATCH, '--log-level', 'ERROR')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn(PLAN_MISMATCH_MARKER, result.stdout, result.stdout)
        self.assertNotIn('unspecified', result.stdout.splitlines(), result.stdout)
        self.assertIn('read_types_mismatch', result.stdout.splitlines(), result.stdout)


class TestQueryReplayMustNotSilentFail(unittest.TestCase):
    """Broken SQL must surface as an error, not as success."""

    def test_local_broken_sql_is_error(self):
        result = run_replay(LOCAL_BINARY, {
            'query_id': 'canary-broken-sql',
            'query_text': 'SELECT FROM;',
            'query_plan': EMPTY_PLAN,
        })
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('Failed queries: 1', result.stdout.splitlines(), result.stdout)

    def test_yt_broken_sql_is_compile_error(self):
        result = run_replay(YT_BINARY, {
            'query_id': 'canary-broken-sql',
            'query_text': 'SELECT FROM;',
            'query_plan': EMPTY_PLAN,
        }, '--log-level', 'ERROR')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('compile_error', result.stdout.splitlines(), result.stdout)
        self.assertNotIn('unspecified', result.stdout.splitlines(), result.stdout)
