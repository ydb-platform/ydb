"""
Compilation of common SQL queries with an empty recorded plan.

If Query Replay starts returning compile_error on these queries,
PR-check fails before nightly Arcadia QR.
"""

import unittest

from helpers import (
    TABLE_T1,
    assert_local_compile_ok,
    assert_yt_ok,
    table_meta,
)


COMPILE_QUERIES = (
    {
        'query_id': 'compile-upsert',
        'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'compile-update',
        'query_text': 'UPDATE `/Root/t1` SET val = 3u WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'compile-delete',
        'query_text': 'DELETE FROM `/Root/t1` WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'compile-insert-returning',
        'query_text': 'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u) RETURNING id;',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'compile-replace-into',
        'query_text': 'REPLACE INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
        **table_meta(TABLE_T1),
    },
    {
        'query_id': 'compile-pk-lookup',
        'query_text': 'SELECT id, val FROM `/Root/t1` WHERE id = 1u;',
        **table_meta(TABLE_T1),
    },
    {
        # datetime2 is linked into both binaries; SQL name is still DateTime::…
        'query_id': 'compile-datetime',
        'query_text': 'SELECT DateTime::FromSeconds(1u);',
    },
)


class TestQueryReplayCompile(unittest.TestCase):
    def test_local_compile_queries(self):
        for query in COMPILE_QUERIES:
            with self.subTest(query_id=query['query_id']):
                assert_local_compile_ok(self, query)

    def test_yt_compile_queries(self):
        for query in COMPILE_QUERIES:
            with self.subTest(query_id=query['query_id']):
                assert_yt_ok(self, query, '--log-level', 'ERROR')
