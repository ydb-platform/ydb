"""Recorded vs recomputed plan: match, deliberate mismatch, known FP xfails."""

import json

import pytest

from helpers import (
    INDEX_IMPL,
    KINDS,
    LOCAL_BINARY,
    PLAN_MISMATCH_MARKER,
    PlanMismatchError,
    TABLE_T1,
    TABLE_T1_INDEXED,
    YT_BINARY,
    assert_plan_ok,
    assert_yt_ok,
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


def _xfail(kind, query, reason, *, id):
    return pytest.param(
        kind,
        query,
        marks=pytest.mark.xfail(
            reason=reason,
            strict=True,
            raises=PlanMismatchError,
        ),
        id=f'{id}-{kind}',
    )


def _xfail_both(query, reason, *, id):
    return tuple(_xfail(kind, query, reason, id=id) for kind in KINDS)


# YDBBUGS-1318. The replay plan may describe the RETURNING projection.
INSERT_RETURNING_PLAN = {
    'query_id': 'plan-insert-returning',
    'query_text': 'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u) RETURNING id;',
    'query_plan': json.dumps({
        'tables': [{
            'name': '/Root/t1',
            'writes': [{'type': 'MultiInsert', 'columns': ['val']}],
        }],
    }),
    **table_meta(TABLE_T1),
}

KNOWN_FALSE_POSITIVE_CASES = (
    *_xfail_both(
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
        'YDBBUGS-1275: UPDATE on indexed table — historical schema columns vs '
        'new/old (+ UpdateIndexes) write shape; drop xfail after normalize',
        id='update-indexes',
    ),
    # Base-table Lookup matches stream-index old-val read; only index writes differ.
    *_xfail_both(
        {
            'query_id': 'plan-extra-writing-new-index',
            'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
            'query_plan': json.dumps({
                'tables': [
                    {
                        'name': '/Root/t1',
                        'reads': [{'type': 'Lookup', 'columns': ['id', 'val']}],
                        'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
                    },
                    {
                        'name': INDEX_IMPL,
                        'writes': [],
                    },
                ],
            }),
            'expected_mismatch_substr': (
                f'Extra write operation in new engine plan for table {INDEX_IMPL}'
            ),
            **table_meta(TABLE_T1_INDEXED),
        },
        'YDBBUGS-1316: ExtraWriting on indexImplTable (old empty writes vs new '
        'index-maintain writes); drop xfail after compare accepts / normalizes',
        id='extra-writing-new-index',
    ),
    *_xfail_both(
        {
            'query_id': 'plan-extra-writing-old-index',
            'query_text': 'UPSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u);',
            'query_plan': json.dumps({
                'tables': [
                    {
                        'name': '/Root/t1',
                        'reads': [{'type': 'Lookup', 'columns': ['id', 'val']}],
                        'writes': [{'type': 'MultiUpsert', 'columns': ['val']}],
                    },
                    {
                        # More index writes than the current engine emits → ExtraWriting old.
                        'name': INDEX_IMPL,
                        'writes': [
                            {'type': 'MultiUpsert', 'columns': []},
                            {'type': 'MultiUpsert', 'columns': ['val']},
                            {'type': 'MultiUpsert', 'columns': ['val', 'id']},
                        ],
                    },
                ],
            }),
            'expected_mismatch_substr': (
                f'Extra write operation in old engine plan for table {INDEX_IMPL}'
            ),
            **table_meta(TABLE_T1_INDEXED),
        },
        'YDBBUGS-1317: ExtraWriting — old plan keeps a separate index write that '
        'new may fold away; drop xfail after compare accepts / normalizes',
        id='extra-writing-old-index',
    ),
)


class TestQueryReplayPlans:
    def test_insert_returning_generated_key(self):
        table = {
            **TABLE_T1,
            'Name': '/Root/Launch',
            'Columns': [
                {
                    **TABLE_T1['Columns'][0],
                    'DefaultKind': 2,  # DEFAULT_KIND_SEQUENCE
                    'DefaultFromSequence': '/Root/Launch/_serial_column_id',
                    'DefaultFromSequencePathId': {'OwnerId': 1, 'TableId': 3},
                },
                {'Name': 'context', 'Id': 2, 'Type': 'String', 'TypeId': 4097},
            ],
        }
        output = assert_yt_ok({
            'query_id': 'return-generated-id',
            'query_text': "INSERT INTO Launch (context) VALUES ('{}') RETURNING id;",
            'query_plan': json.dumps({'tables': [{
                'name': '/Root/Launch',
                'writes': [{'type': 'MultiInsert', 'columns': ['context', 'id']}],
            }]}),
            **table_meta(table),
        })
        assert 'recorded [context, id], replay [id]' in output, output

    @pytest.mark.parametrize('columns', [['val'], ['val', 'id']])
    def test_insert_returning_write_columns(self, columns):
        plan = json.loads(INSERT_RETURNING_PLAN['query_plan'])
        plan['tables'][0]['writes'][0]['columns'] = columns
        query = {**INSERT_RETURNING_PLAN, 'query_plan': json.dumps(plan)}
        assert_plan_ok('yt', query)

    @pytest.mark.parametrize('returning', [' RETURNING id', ''])
    def test_real_insert_write_mismatch(self, returning):
        plan = json.loads(INSERT_RETURNING_PLAN['query_plan'])
        plan['tables'][0]['writes'][0]['columns'] = ['other', 'id']
        query = {
            **INSERT_RETURNING_PLAN,
            'query_text': f'INSERT INTO `/Root/t1` (id, val) VALUES (1u, 2u){returning};',
            'query_plan': json.dumps(plan),
        }
        result = run_replay(YT_BINARY, query)
        assert 'write_columns_mismatch' in result.stdout.splitlines(), result.stdout
        assert 'table /Root/t1, recorded [other, id], replay [id' in result.stdout, result.stdout

    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('query', MATCHING_PLANS, ids=lambda q: q['query_id'])
    def test_matching_plans(self, query, kind):
        assert_plan_ok(kind, query)

    @pytest.mark.parametrize('kind,query', KNOWN_FALSE_POSITIVE_CASES)
    def test_matching_plans_known_false_positives(self, kind, query):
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
