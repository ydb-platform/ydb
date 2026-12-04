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
# alone is enough for fixtures that only care about compile_error regressions.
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

GUC_MARKER_USER = 'qr_guc_user'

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


def _query_label(query):
    return query.get('query_id') or query.get('query_text') or '<unknown query>'


def fail_msg(label, what, output):
    return f'{label}: {what}\n----- replay output -----\n{output}'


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
    label = _query_label(query)
    result = run_replay(LOCAL_BINARY, query, **run_kwargs)
    output = result.stdout
    test_case.assertEqual(
        result.returncode, 0,
        fail_msg(label, f'local replay exit code {result.returncode}, expected 0', output),
    )
    test_case.assertIn(
        'Successful queries: 1', output.splitlines(),
        fail_msg(label, 'expected Successful queries: 1', output),
    )
    test_case.assertIn(
        'Failed queries: 0', output.splitlines(),
        fail_msg(label, 'expected Failed queries: 0', output),
    )
    return output


def assert_local_plan_ok(test_case, query):
    """Local CLI: compile ok AND no plan mismatch diagnostic."""
    label = _query_label(query)
    output = assert_local_compile_ok(test_case, query)
    test_case.assertNotIn(
        PLAN_MISMATCH_MARKER, output,
        fail_msg(
            label,
            f'unexpected plan mismatch diagnostic {PLAN_MISMATCH_MARKER!r}',
            output,
        ),
    )
    return output


def assert_yt_ok(test_case, query, *options):
    # Local --query mode always exits 0; success is printed as fail_reason "unspecified".
    label = _query_label(query)
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    test_case.assertEqual(
        result.returncode, 0,
        fail_msg(label, f'yt replay exit code {result.returncode}, expected 0', output),
    )
    test_case.assertIn(
        'unspecified', output.splitlines(),
        fail_msg(label, 'expected YT fail_reason "unspecified" (success)', output),
    )
    test_case.assertNotIn(
        'compile_error', output.splitlines(),
        fail_msg(label, 'unexpected YT fail_reason "compile_error"', output),
    )
    test_case.assertNotIn(
        PLAN_MISMATCH_MARKER, output,
        fail_msg(
            label,
            f'unexpected plan mismatch diagnostic {PLAN_MISMATCH_MARKER!r}',
            output,
        ),
    )
    return output


def guc_dump_bodies(output):
    """Bodies after each `Replay GUC:` marker (SerializeToString is multi-line)."""
    return output.split('Replay GUC:')[1:]


def assert_guc_imported_on_retry(test_case, output, *, after=None, query=None):
    """Require the legacy-retry host dump to contain the recorded session marker.

    If `after` is set (YT TRACE fallback line), inspect the first dump in that
    suffix — that is the rebuilt host. Otherwise require ≥2 dumps and check the last.
    """
    label = _query_label(query) if query else 'guc-retry'
    if after is not None:
        _, found, haystack = output.partition(after)
        test_case.assertTrue(
            found,
            fail_msg(label, f'missing fallback marker {after!r} before GUC check', output),
        )
        dumps = guc_dump_bodies(haystack)
        test_case.assertTrue(
            dumps,
            fail_msg(
                label,
                f'no Replay GUC dump after {after!r} (legacy retry host)',
                output,
            ),
        )
        test_case.assertIn(
            GUC_MARKER_USER, dumps[0],
            fail_msg(
                label,
                f'retry-host GUC dump missing session marker {GUC_MARKER_USER!r}',
                dumps[0],
            ),
        )
        return dumps[0]

    dumps = guc_dump_bodies(output)
    test_case.assertGreaterEqual(
        len(dumps), 2,
        fail_msg(
            label,
            f'expected >=2 Replay GUC dumps (initial + legacy retry), got {len(dumps)}',
            output,
        ),
    )
    test_case.assertIn(
        GUC_MARKER_USER, dumps[-1],
        fail_msg(
            label,
            f'last (retry) GUC dump missing session marker {GUC_MARKER_USER!r}',
            dumps[-1],
        ),
    )
    return dumps[-1]


def assert_legacy_retry(test_case, output, first_fail_marker, *, query=None):
    """Require NewRBO failure then legacy compilation in TRACE output."""
    label = _query_label(query) if query else 'legacy-retry'
    _, found, retry_output = output.partition(first_fail_marker)
    test_case.assertTrue(
        found,
        fail_msg(
            label,
            f'missing NewRBO fallback marker {first_fail_marker!r}',
            output,
        ),
    )
    test_case.assertIn(
        'YqlTransformer:', retry_output,
        fail_msg(
            label,
            'missing legacy optimizer compile (YqlTransformer:) after fallback',
            output,
        ),
    )
    return retry_output


def assert_local_sql_compile_error(test_case, query):
    """Local CLI must surface a compile diagnostic, not only a failed counter."""
    label = _query_label(query)
    result = run_replay(LOCAL_BINARY, query)
    output = result.stdout
    test_case.assertNotEqual(
        result.returncode, 0,
        fail_msg(label, 'local broken SQL must exit non-zero', output),
    )
    test_case.assertIn(
        'Failed queries: 1', output.splitlines(),
        fail_msg(label, 'expected Failed queries: 1', output),
    )
    test_case.assertIn(
        'Successful queries: 0', output.splitlines(),
        fail_msg(label, 'expected Successful queries: 0', output),
    )
    test_case.assertIn(
        'Failed to compile query:', output,
        fail_msg(label, 'missing "Failed to compile query:" diagnostic', output),
    )
    _, _, diagnostic = output.partition('Failed to compile query:')
    test_case.assertTrue(
        diagnostic.strip(),
        fail_msg(label, '"Failed to compile query:" has empty diagnostic body', output),
    )
    # YQL issues use "Error:"; distinguishes parser/compile failures from a bare
    # ReplyInternalError that only flips Success=false.
    test_case.assertIn(
        'Error:', diagnostic,
        fail_msg(label, 'compile diagnostic missing YQL "Error:" issue text', output),
    )
    return output


def assert_yt_sql_compile_error(test_case, query, *options):
    label = _query_label(query)
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    test_case.assertEqual(
        result.returncode, 0,
        fail_msg(label, f'yt replay exit code {result.returncode}, expected 0', output),
    )
    test_case.assertIn(
        'compile_error', output.splitlines(),
        fail_msg(label, 'expected YT fail_reason "compile_error"', output),
    )
    test_case.assertNotIn(
        'unspecified', output.splitlines(),
        fail_msg(label, 'broken SQL must not report YT success "unspecified"', output),
    )
    test_case.assertIn(
        'Failed to compile query:', output,
        fail_msg(label, 'missing "Failed to compile query:" diagnostic', output),
    )
    return output
