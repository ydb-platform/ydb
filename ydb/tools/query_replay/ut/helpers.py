"""Shared helpers for offline query_replay / query_replay_yt --query fixtures."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from pathlib import Path

import yatest.common


LOCAL_BINARY = 'ydb/tools/query_replay/ydb_query_replay'
YT_BINARY = 'ydb/tools/query_replay_yt/query_replay_yt'

# Empty recorded plan: CheckQueryPlan only walks *old* tables, so compile success
# alone is enough. Use this for canaries that must catch new compile_error noise.
EMPTY_PLAN = json.dumps({'tables': []})

PLAN_MISMATCH_MARKER = 'Found plan mismatch'

# Opt-in compiler diagnostic (see MaybeDumpReplayGuc). Off by default so real
# captures do not leak ydb_user / session settings into job logs.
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
    # Field name matches TKqpTableMetadataProto (historical typo).
    'KeyColunmNames': ['id'],
}

GUC_MARKER_USER = 'qr_smoke_guc_user'

# Marker lives only in session_settings once: a first-attempt dump cannot inflate
# marker counts enough to hide an empty re-import on the legacy retry host.
GUC_SETTINGS = {
    'guc_settings': {
        'settings': {
            'ydb_database': 'Root',
        },
        'session_settings': {
            'ydb_database': 'Root',
            'ydb_user': GUC_MARKER_USER,
        },
        'rollback_settings': {
            'ydb_database': 'Root',
        },
    },
}


def table_meta(*tables):
    return {
        'table_meta_serialization_type': 2,  # EMetaSerializationType::Json
        'table_metadata': [json.dumps(t) for t in tables],
    }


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


def assert_local_compile_ok(test_case, query, **run_kwargs):
    """Local CLI: compile-only success. Plan mismatches still leave Success=true."""
    result = run_replay(LOCAL_BINARY, query, **run_kwargs)
    test_case.assertEqual(result.returncode, 0, result.stdout)
    test_case.assertIn('Successful queries: 1', result.stdout.splitlines(), result.stdout)
    test_case.assertIn('Failed queries: 0', result.stdout.splitlines(), result.stdout)
    return result.stdout


def assert_local_plan_ok(test_case, query):
    """Local CLI: compile ok AND no plan mismatch diagnostic."""
    output = assert_local_compile_ok(test_case, query)
    test_case.assertNotIn(PLAN_MISMATCH_MARKER, output, output)
    return output


def assert_yt_ok(test_case, query, *options):
    # Local --query mode always exits 0; success is printed as fail_reason "unspecified".
    result = run_replay(YT_BINARY, query, *options)
    test_case.assertEqual(result.returncode, 0, result.stdout)
    test_case.assertIn('unspecified', result.stdout.splitlines(), result.stdout)
    test_case.assertNotIn('compile_error', result.stdout.splitlines(), result.stdout)
    test_case.assertNotIn(PLAN_MISMATCH_MARKER, result.stdout, result.stdout)
    return result.stdout


def guc_dump_bodies(output):
    """Bodies after each `Replay GUC:` marker (SerializeToString is multi-line)."""
    return output.split('Replay GUC:')[1:]


def assert_guc_imported_on_retry(test_case, output, *, after=None):
    """Require the legacy-retry host dump to contain the recorded session marker.

    If `after` is set (YT TRACE fallback line), inspect the first dump in that
    suffix — that is the rebuilt host. Otherwise require ≥2 dumps and check the last.
    """
    if after is not None:
        _, found, haystack = output.partition(after)
        test_case.assertTrue(found, output)
        dumps = guc_dump_bodies(haystack)
        test_case.assertTrue(dumps, output)
        test_case.assertIn(GUC_MARKER_USER, dumps[0], output)
        return dumps[0]

    dumps = guc_dump_bodies(output)
    test_case.assertGreaterEqual(len(dumps), 2, output)
    test_case.assertIn(GUC_MARKER_USER, dumps[-1], output)
    return dumps[-1]


def assert_legacy_retry(test_case, output, first_fail_marker):
    """Require NewRBO failure then legacy compilation in TRACE output."""
    _, found, retry_output = output.partition(first_fail_marker)
    test_case.assertTrue(found, output)
    test_case.assertIn('YqlTransformer:', retry_output, output)
    return retry_output


def assert_local_sql_compile_error(test_case, query):
    """Local CLI must surface a compile diagnostic, not only a failed counter."""
    result = run_replay(LOCAL_BINARY, query)
    test_case.assertNotEqual(result.returncode, 0, result.stdout)
    test_case.assertIn('Failed queries: 1', result.stdout.splitlines(), result.stdout)
    test_case.assertIn('Successful queries: 0', result.stdout.splitlines(), result.stdout)
    test_case.assertIn('Failed to compile query:', result.stdout, result.stdout)
    _, _, diagnostic = result.stdout.partition('Failed to compile query:')
    test_case.assertTrue(diagnostic.strip(), result.stdout)
    # YQL issues use "Error:"; distinguishes parser/compile failures from a bare
    # ReplyInternalError that only flips Success=false.
    test_case.assertIn('Error:', diagnostic, result.stdout)
    return result.stdout


def assert_yt_sql_compile_error(test_case, query, *options):
    result = run_replay(YT_BINARY, query, *options)
    test_case.assertEqual(result.returncode, 0, result.stdout)
    test_case.assertIn('compile_error', result.stdout.splitlines(), result.stdout)
    test_case.assertNotIn('unspecified', result.stdout.splitlines(), result.stdout)
    test_case.assertIn('Failed to compile query:', result.stdout, result.stdout)
    return result.stdout


# Backwards-compatible aliases used by older call sites / reviews.
assert_local_ok = assert_local_compile_ok
assert_guc_imported = assert_guc_imported_on_retry
