"""Shared helpers for query_replay / query_replay_yt --query fixtures."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from pathlib import Path

import yatest.common


LOCAL_BINARY = 'ydb/tools/query_replay/ydb_query_replay'
YT_BINARY = 'ydb/tools/query_replay_yt/query_replay_yt'
KINDS = ('local', 'yt')

# Empty recorded plan → CheckQueryPlan walks no old tables (compile-only).
EMPTY_PLAN = json.dumps({'tables': []})
PLAN_MISMATCH_MARKER = 'Found plan mismatch'

# Opt-in only; never set in production QR pipelines (may contain ydb_user).
DUMP_GUC_ENV = {'YDB_QUERY_REPLAY_DUMP_GUC': '1'}

TABLE_T1 = {
    'DoesExist': True,
    'Cluster': 'local',
    'Name': '/Root/t1',
    'PathId': {'OwnerId': 1, 'TableId': 1},
    'SchemaVersion': 1,
    'Kind': 1,  # EKikimrTableKind::Datashard
    'Columns': [
        {'Name': 'id', 'Id': 1, 'Type': 'Uint64', 'TypeId': 4, 'NotNull': True},
        {'Name': 'val', 'Id': 2, 'Type': 'Uint64', 'TypeId': 4, 'NotNull': False},
    ],
    'KeyColunmNames': ['id'],  # matches TKqpTableMetadataProto typo
}

# Global sync secondary index on `val` (Type/State = TIndexDescription::EType/EIndexState).
TABLE_T1_INDEXED = {
    **TABLE_T1,
    'Indexes': [{
        'Name': 'idx_val',
        'Type': 0,  # GlobalSync
        'State': 1,  # Ready
        'SchemaVersion': 1,
        'LocalPathId': 2,
        'PathOwnerId': 1,
        'KeyColumns': ['val'],
    }],
    'SecondaryGlobalIndexMetadata': [{
        'DoesExist': True,
        'Cluster': 'local',
        'Name': '/Root/t1/idx_val/indexImplTable',
        'PathId': {'OwnerId': 1, 'TableId': 2},
        'SchemaVersion': 1,
        'Kind': 1,
        'Columns': [
            {'Name': 'val', 'Id': 1, 'Type': 'Uint64', 'TypeId': 4, 'NotNull': False},
            {'Name': 'id', 'Id': 2, 'Type': 'Uint64', 'TypeId': 4, 'NotNull': True},
        ],
        'KeyColunmNames': ['val', 'id'],
    }],
}

INDEX_IMPL = '/Root/t1/idx_val/indexImplTable'

GUC_MARKER_USER = 'qr_guc_user'

# Marker only in session_settings once (avoids inflated counts from one dump).
GUC_SETTINGS = {
    'guc_settings': {
        'settings': {'ydb_database': 'Root'},
        'session_settings': {
            'ydb_database': 'Root',
            'ydb_user': GUC_MARKER_USER,
        },
        'rollback_settings': {'ydb_database': 'Root'},
    },
}


def table_meta(*tables):
    return {
        'table_meta_serialization_type': 2,  # EMetaSerializationType::Json
        'table_metadata': [json.dumps(t) for t in tables],
    }


def _qid(query):
    return query.get('query_id', '<unknown>')


def _msg(query, output):
    return f'{_qid(query)}\n{output}'


def run_replay(binary, query, *options, timeout=60, env=None):
    replay_details = {
        'query_type': 'QUERY_TYPE_SQL_DML',
        'query_cluster': 'local',
        'query_database': '/Root',
        'query_plan': EMPTY_PLAN,
        'table_metadata': json.dumps([]),
        **query,
    }
    run_env = os.environ.copy()
    if env:
        run_env.update(env)
    with tempfile.TemporaryDirectory() as workdir:
        query_file = Path(workdir) / 'query.json'
        query_file.write_text(json.dumps(replay_details), encoding='utf-8')
        return subprocess.run(
            [yatest.common.binary_path(binary), '--query', str(query_file), *options],
            cwd=workdir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
            env=run_env,
        )


def guc_dump_bodies(output):
    return output.split('Replay GUC:')[1:]


def assert_local_compile_ok(test_case, query, **run_kwargs):
    """Local CLI compile success. Plan mismatch still leaves Success=true."""
    result = run_replay(LOCAL_BINARY, query, **run_kwargs)
    output = result.stdout
    test_case.assertEqual(result.returncode, 0, _msg(query, output))
    test_case.assertIn('Successful queries: 1', output.splitlines(), _msg(query, output))
    test_case.assertIn('Failed queries: 0', output.splitlines(), _msg(query, output))
    return output


def assert_local_plan_ok(test_case, query):
    output = assert_local_compile_ok(test_case, query)
    test_case.assertNotIn(PLAN_MISMATCH_MARKER, output, _msg(query, output))
    return output


def assert_local_retry_ok(test_case, query):
    """Local compile succeeds and StartCompilation ran twice (NewRBO→legacy).

    Local CLI has no TRACE fallback line; opt-in GUC dumps once per StartCompilation.
    """
    output = assert_local_compile_ok(test_case, query, env=DUMP_GUC_ENV)
    dumps = guc_dump_bodies(output)
    test_case.assertGreaterEqual(
        len(dumps), 2,
        _msg(query, f'expected >=2 Replay GUC dumps (retry), got {len(dumps)}\n{output}'),
    )
    return output


def assert_yt_ok(test_case, query, *options):
    """YT --query always exits 0; success is fail_reason line `unspecified`."""
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    test_case.assertEqual(result.returncode, 0, _msg(query, output))
    test_case.assertIn('unspecified', output.splitlines(), _msg(query, output))
    test_case.assertNotIn('compile_error', output.splitlines(), _msg(query, output))
    test_case.assertNotIn(PLAN_MISMATCH_MARKER, output, _msg(query, output))
    return output


def assert_legacy_retry(test_case, output, fallback_marker, query):
    _, found, retry_output = output.partition(fallback_marker)
    test_case.assertTrue(found, _msg(query, output))
    test_case.assertIn('YqlTransformer:', retry_output, _msg(query, output))
    return retry_output


def assert_yt_legacy_retry_ok(test_case, query, fallback_marker, *, env=None):
    result = run_replay(YT_BINARY, query, '--log-level', 'TRACE', env=env)
    output = result.stdout
    test_case.assertEqual(result.returncode, 0, _msg(query, output))
    retry_output = assert_legacy_retry(test_case, output, fallback_marker, query)
    test_case.assertIn('unspecified', retry_output.splitlines(), _msg(query, output))
    return output, retry_output


def assert_guc_on_retry_dump(test_case, output, query):
    """Last Replay GUC dump (legacy retry host) still has the session marker."""
    dumps = guc_dump_bodies(output)
    test_case.assertGreaterEqual(len(dumps), 2, _msg(query, output))
    test_case.assertIn(GUC_MARKER_USER, dumps[-1], _msg(query, dumps[-1]))


def assert_local_sql_compile_error(test_case, query):
    result = run_replay(LOCAL_BINARY, query)
    output = result.stdout
    test_case.assertNotEqual(result.returncode, 0, _msg(query, output))
    test_case.assertIn('Failed to compile query:', output, _msg(query, output))
    return output


def assert_yt_sql_compile_error(test_case, query, *options):
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    test_case.assertEqual(result.returncode, 0, _msg(query, output))
    test_case.assertIn('compile_error', output.splitlines(), _msg(query, output))
    test_case.assertNotIn('unspecified', output.splitlines(), _msg(query, output))
    return output


def assert_compile_ok(test_case, kind, query):
    if kind == 'local':
        return assert_local_compile_ok(test_case, query)
    return assert_yt_ok(test_case, query, '--log-level', 'ERROR')


def assert_plan_ok(test_case, kind, query):
    if kind == 'local':
        return assert_local_plan_ok(test_case, query)
    return assert_yt_ok(test_case, query, '--log-level', 'ERROR')


def assert_sql_compile_error(test_case, kind, query):
    if kind == 'local':
        return assert_local_sql_compile_error(test_case, query)
    return assert_yt_sql_compile_error(test_case, query, '--log-level', 'ERROR')


def assert_retry_ok(test_case, kind, query, fallback_marker, *, env=None):
    if kind == 'local':
        return assert_local_retry_ok(test_case, query)
    output, _ = assert_yt_legacy_retry_ok(test_case, query, fallback_marker, env=env)
    return output
