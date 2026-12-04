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


def _xfail(query, ticket, *, id):
    return pytest.param(query, marks=pytest.mark.xfail(reason=ticket, strict=True), id=id)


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

KNOWN_FPS = (
    _xfail(INSERT_RETURNING, 'YDBBUGS-1318', id='insert-returning'),
    _xfail(UPDATE_WITH_INDEX, 'YDBBUGS-1275', id='update-indexes'),
    _xfail(UPSERT_INDEX_EXTRA_NEW, 'YDBBUGS-1316', id='extra-writing-new-index'),
    _xfail(UPSERT_INDEX_EXTRA_OLD, 'YDBBUGS-1317', id='extra-writing-old-index'),
)


class TestQueryReplayKnownFalsePositives(unittest.TestCase):
    @pytest.mark.parametrize('kind', ['local', 'yt'])
    @pytest.mark.parametrize('query', KNOWN_FPS)
    def test_plan_matches(self, query, kind):
        if kind == 'local':
            assert_local_plan_ok(self, query)
        else:
            assert_yt_ok(self, query, '--log-level', 'ERROR')
