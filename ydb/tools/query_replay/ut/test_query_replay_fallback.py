"""Legacy compilation and GUC import, with or without a new RBO retry."""

import json

import pytest

from ydb.core.protos import table_service_config_pb2

from helpers import (
    DUMP_GUC_ENV,
    GUC_SETTINGS,
    KINDS,
    TABLE_T1,
    assert_guc_on_last_compile,
    assert_legacy_retry,
    assert_local_compile_ok,
    assert_no_guc_dump,
    assert_yt_ok,
    guc_dump_bodies,
    table_meta,
)


SERVICE_DEFAULTS = table_service_config_pb2.TTableServiceConfig()
ROW_TABLE_FALLBACK = 'Fallback due to row table flag'
FORCED_FALLBACK = 'Forced fallback to legacy optimizer'
MULTIPLE_STATEMENTS_FALLBACK = 'Fallback due to multiple statements flag'

REPLAY_CASES = (
    (
        FORCED_FALLBACK,
        {
            'query_id': 'force-legacy-fallback',
            'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
        },
    ),
    (
        ROW_TABLE_FALLBACK if SERVICE_DEFAULTS.EnableFallbackOnRowTables else MULTIPLE_STATEMENTS_FALLBACK,
        {
            'query_id': 'multiple-statements-fallback',
            # Row-table fallback is checked before the multi-statement policy.
            'query_text': 'SELECT id FROM `/Root/t1`; SELECT 1;',
            'query_plan': json.dumps({
                'tables': [{'name': '/Root/t1', 'reads': [{'type': 'FullScan', 'columns': ['id']}]}],
            }),
            **table_meta(TABLE_T1),
        },
    ),
)

GUC_FALLBACK_RETRY = {
    'query_id': 'guc-with-legacy-fallback',
    'query_text': "PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true'; SELECT 1;",
    **GUC_SETTINGS,
}


def check_legacy_compilation(kind, query, fallback_marker):
    if kind == 'local':
        output = assert_local_compile_ok(query, env=DUMP_GUC_ENV)
    else:
        output = assert_yt_ok(query, '--log-level', 'TRACE', env=DUMP_GUC_ENV)
        if SERVICE_DEFAULTS.EnableNewRBO:
            retry_output = assert_legacy_retry(output, fallback_marker, query)
            assert 'unspecified' in retry_output.splitlines(), output
        else:
            assert fallback_marker not in output, output
            assert 'YqlTransformer:' in output, output

    # Replay imports the GUC settings once per compilation attempt.
    expected_attempts = 2 if SERVICE_DEFAULTS.EnableNewRBO else 1
    assert len(guc_dump_bodies(output)) == expected_attempts, output
    return output


class TestQueryReplayFallback:
    @pytest.mark.parametrize('kind', KINDS)
    @pytest.mark.parametrize(
        'fallback_marker,query',
        REPLAY_CASES,
        ids=[query['query_id'] for _, query in REPLAY_CASES],
    )
    def test_replay_retries_with_legacy_optimizer(self, fallback_marker, query, kind):
        check_legacy_compilation(kind, query, fallback_marker)

    @pytest.mark.parametrize('kind', KINDS)
    def test_guc_survives_legacy_fallback_retry(self, kind):
        output = check_legacy_compilation(kind, GUC_FALLBACK_RETRY, FORCED_FALLBACK)
        assert_guc_on_last_compile(output, GUC_FALLBACK_RETRY)

    @pytest.mark.parametrize('kind', KINDS)
    def test_guc_dump_off_by_default(self, kind):
        assert_no_guc_dump(kind, GUC_FALLBACK_RETRY)
