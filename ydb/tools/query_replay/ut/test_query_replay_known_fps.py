"""
Expected-correct plan comparisons that currently fail as known QR false-positives.

Assert the behavior we want after the tooling fix; mark xfail until then.
When a ticket is fixed, remove the matching xfail (strict=True will XPASS).
"""

import json
import unittest

import pytest

from helpers import (
    INDEX_IMPL,
    TABLE_T1,
    TABLE_T1_INDEXED,
    assert_local_plan_ok,
    assert_yt_ok,
    table_meta,
)


# Historical INSERT RETURNING write columns still list the data column.
# Current plan after RETURNING/output-transform often keeps only PK → strip → [].
INSERT_RETURNING = {
    'query_id': 'xfail-insert-returning',
    'query_text': 'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u) RETURNING id;',
    'query_plan': json.dumps({
        'tables': [{
            'name': '/Root/t1',
            'writes': [{'type': 'MultiInsert', 'columns': ['val']}],
        }],
    }),
    **table_meta(TABLE_T1),
}

# Historical UPDATE write columns use real schema names; current often emits new/old
# (and may fold index sinks into UpdateIndexes).
UPDATE_WITH_INDEX = {
    'query_id': 'xfail-update-indexes',
    'query_text': 'UPDATE `/Root/t1` SET val = 3u WHERE id = 1u;',
    'query_plan': json.dumps({
        'tables': [{
            'name': '/Root/t1',
            'reads': [{'type': 'Lookup', 'columns': ['id', 'val']}],
            'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
        }],
    }),
    **table_meta(TABLE_T1_INDEXED),
}

# Old plan has no index write ops; new plan may add writes on indexImplTable.
UPSERT_INDEX_EXTRA_NEW = {
    'query_id': 'xfail-extra-writing-new-index',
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
}

# Old plan still lists a separate index write; new plan may fold it away / shrink writes.
UPSERT_INDEX_EXTRA_OLD = {
    'query_id': 'xfail-extra-writing-old-index',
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
}


class TestQueryReplayKnownFalsePositives(unittest.TestCase):
    @pytest.mark.xfail(reason='YDBBUGS-1318', strict=True)
    def test_local_insert_returning_plan_matches(self):
        assert_local_plan_ok(self, INSERT_RETURNING)

    @pytest.mark.xfail(reason='YDBBUGS-1318', strict=True)
    def test_yt_insert_returning_plan_matches(self):
        assert_yt_ok(self, INSERT_RETURNING, '--log-level', 'ERROR')

    @pytest.mark.xfail(reason='YDBBUGS-1275', strict=True)
    def test_local_update_with_index_plan_matches(self):
        assert_local_plan_ok(self, UPDATE_WITH_INDEX)

    @pytest.mark.xfail(reason='YDBBUGS-1275', strict=True)
    def test_yt_update_with_index_plan_matches(self):
        assert_yt_ok(self, UPDATE_WITH_INDEX, '--log-level', 'ERROR')

    @pytest.mark.xfail(reason='YDBBUGS-1316', strict=True)
    def test_local_index_extra_writing_new_plan_matches(self):
        assert_local_plan_ok(self, UPSERT_INDEX_EXTRA_NEW)

    @pytest.mark.xfail(reason='YDBBUGS-1316', strict=True)
    def test_yt_index_extra_writing_new_plan_matches(self):
        assert_yt_ok(self, UPSERT_INDEX_EXTRA_NEW, '--log-level', 'ERROR')

    @pytest.mark.xfail(reason='YDBBUGS-1317', strict=True)
    def test_local_index_extra_writing_old_plan_matches(self):
        assert_local_plan_ok(self, UPSERT_INDEX_EXTRA_OLD)

    @pytest.mark.xfail(reason='YDBBUGS-1317', strict=True)
    def test_yt_index_extra_writing_old_plan_matches(self):
        assert_yt_ok(self, UPSERT_INDEX_EXTRA_OLD, '--log-level', 'ERROR')
