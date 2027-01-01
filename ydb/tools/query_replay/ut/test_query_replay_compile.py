"""Compile canaries with an empty recorded plan (shapes not covered by plans suite)."""

from copy import deepcopy

import pytest

from helpers import (
    KINDS,
    LOCAL_BINARY,
    TABLE_T1,
    TABLE_T1_INDEXED,
    YT_BINARY,
    assert_compile_ok,
    assert_sql_compile_error,
    run_replay,
    table_meta,
)


# UPSERT / DELETE / PK Lookup compile is already implied by matching-plan cases.
COMPILE_QUERIES = (
    {
        'query_id': 'compile-update',
        'query_text': 'UPDATE `/Root/t1` SET val = 3u WHERE id = 1u;',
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
        # datetime2 is linked into both binaries; SQL name is still DateTime::…
        'query_id': 'compile-datetime',
        'query_text': 'SELECT DateTime::FromSeconds(1u);',
    },
)


class TestQueryReplayCompile:
    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('query', COMPILE_QUERIES, ids=lambda q: q['query_id'])
    def test_compile_queries(self, query, kind):
        assert_compile_ok(kind, query)

    @pytest.mark.parametrize('kind', KINDS)
    def test_index_schema_race_is_skipped(self, kind):
        table = deepcopy(TABLE_T1_INDEXED)
        table['SecondaryGlobalIndexMetadata'][0]['DoesExist'] = False
        query = {
            'query_id': 'index-schema-race',
            'query_text': 'SELECT id FROM `/Root/t1` VIEW idx_val WHERE 0 = 1;',
            **table_meta(table),
        }
        result = run_replay(LOCAL_BINARY if kind == 'local' else YT_BINARY, query)
        output = result.stdout
        lines = output.splitlines()
        assert result.returncode == 0, output
        assert 'Failed to compile query:' not in output, output
        if kind == 'local':
            assert 'Successful queries: 0' in lines, output
            assert 'Skipped index schema races: 1' in lines, output
            assert 'Failed queries: 0' in lines, output
        else:
            assert 'skipped_index_schema_race' in lines, output
            assert 'compile_error' not in lines, output
            assert 'Index was concurrently dropped or its scheme changed during query compilation' in output, output
            assert 'code: 2003' in output, output

    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize('index', [
        'missing_idx',
        'Index was concurrently dropped or its scheme changed during query compilation',
    ])
    def test_missing_index_stays_compile_error(self, kind, index):
        query = {
            'query_id': 'missing-index',
            'query_text': f'SELECT id FROM `/Root/t1` VIEW `{index}`;',
            **table_meta(TABLE_T1_INDEXED),
        }
        output = assert_sql_compile_error(kind, query)
        assert 'Required global index not found' in output, output
        assert 'code: 2003' in output, output
