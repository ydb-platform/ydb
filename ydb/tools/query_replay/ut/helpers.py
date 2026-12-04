"""Shared helpers for query_replay / query_replay_yt --query fixtures."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import tempfile
from pathlib import Path

import yatest.common
from ydb.core.protos import kqp_pb2


LOCAL_BINARY = 'ydb/tools/query_replay/ydb_query_replay'
YT_BINARY = 'ydb/tools/query_replay_yt/query_replay_yt'
KINDS = ('local', 'yt')

# Empty recorded plan → CheckQueryPlan walks no old tables (compile-only).
EMPTY_PLAN = json.dumps({'tables': []})
PLAN_MISMATCH_MARKER = 'Found plan mismatch'
REPLAY_GUC_MARKER = 'Replay GUC:'


class PlanMismatchError(AssertionError):
    """Recorded plan still disagrees with the recomputed one.

    Known-FP xfails use ``raises=PlanMismatchError`` so compile/process
    failures stay hard fails; drop those xfails once the ticket is fixed.
    """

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

# Distinct markers per map so a partial re-import / map mix-up fails the canary.
GUC_ACTIVE_USER = 'qr_guc_active'
GUC_SESSION_USER = 'qr_guc_session'
GUC_ROLLBACK_USER = 'qr_guc_rollback'
GUC_MARKER_USERS = (GUC_ACTIVE_USER, GUC_SESSION_USER, GUC_ROLLBACK_USER)

GUC_SETTINGS = {
    'guc_settings': {
        'settings': {
            'ydb_database': 'Root',
            'ydb_user': GUC_ACTIVE_USER,
        },
        'session_settings': {
            'ydb_database': 'Root',
            'ydb_user': GUC_SESSION_USER,
        },
        'rollback_settings': {
            'ydb_database': 'Root',
            'ydb_user': GUC_ROLLBACK_USER,
        },
    },
}


def table_meta(*tables):
    """JSON diagnostics metadata (EMetaSerializationType::Json)."""
    return {
        'table_meta_serialization_type': 2,
        'table_metadata': [json.dumps(t) for t in tables],
    }


def _table_dict_to_proto(table):
    """Build TKqpTableMetadataProto from the same dict shape as table_meta JSON."""
    proto = kqp_pb2.TKqpTableMetadataProto()
    proto.DoesExist = table['DoesExist']
    proto.Cluster = table['Cluster']
    proto.Name = table['Name']
    proto.PathId.OwnerId = table['PathId']['OwnerId']
    proto.PathId.TableId = table['PathId']['TableId']
    proto.SchemaVersion = table['SchemaVersion']
    proto.Kind = table['Kind']
    for col in table['Columns']:
        column = proto.Columns.add()
        column.Name = col['Name']
        column.Id = col['Id']
        column.Type = col['Type']
        column.TypeId = col['TypeId']
        column.NotNull = col['NotNull']
    for key in table['KeyColunmNames']:
        proto.KeyColunmNames.append(key)
    return proto


def table_meta_encoded_proto(*tables):
    """Capture-style metadata (EMetaSerializationType::EncodedProto).

    Production AddMessageToReplayLog stores table_metadata as a JSON *string*
    whose value is an array of base64-encoded TKqpTableMetadataProto blobs.
    """
    encoded = [
        base64.b64encode(_table_dict_to_proto(table).SerializeToString()).decode('ascii')
        for table in tables
    ]
    return {
        'table_meta_serialization_type': 1,
        'table_metadata': json.dumps(encoded),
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
    # Do not inherit dump flag from the parent; tests opt in via env=.
    run_env.pop('YDB_QUERY_REPLAY_DUMP_GUC', None)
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
    return output.split(REPLAY_GUC_MARKER)[1:]


def parse_guc_dump(dump_body):
    """Dump suffix is `query_id=… {json}…`; decode only the first JSON value."""
    start = dump_body.find('{')
    assert start >= 0, dump_body
    value, _ = json.JSONDecoder().raw_decode(dump_body[start:])
    return value['guc_settings']


def assert_local_compile_ok(query, **run_kwargs):
    """Local CLI compile success. Plan mismatch still leaves Success=true."""
    result = run_replay(LOCAL_BINARY, query, **run_kwargs)
    output = result.stdout
    assert result.returncode == 0, _msg(query, output)
    lines = output.splitlines()
    assert 'Successful queries: 1' in lines, _msg(query, output)
    assert 'Failed queries: 0' in lines, _msg(query, output)
    return output


def assert_local_plan_ok(query):
    output = assert_local_compile_ok(query)
    if PLAN_MISMATCH_MARKER in output:
        raise PlanMismatchError(_msg(query, output))
    return output


def assert_local_retry_ok(query):
    """Local compile succeeds and StartCompilation ran twice (NewRBO→legacy).

    Local CLI has no TRACE fallback line; opt-in GUC dumps once per StartCompilation.
    """
    output = assert_local_compile_ok(query, env=DUMP_GUC_ENV)
    dumps = guc_dump_bodies(output)
    assert len(dumps) >= 2, _msg(
        query, f'expected >=2 Replay GUC dumps (retry), got {len(dumps)}\n{output}',
    )
    return output


def assert_yt_ok(query, *options):
    """YT --query always exits 0; success is fail_reason line `unspecified`."""
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    assert result.returncode == 0, _msg(query, output)
    # Raise PlanMismatchError before unspecified checks so known-FP xfails
    # do not swallow compile_error / missing success as the same XFAIL.
    if PLAN_MISMATCH_MARKER in output:
        raise PlanMismatchError(_msg(query, output))
    lines = output.splitlines()
    assert 'unspecified' in lines, _msg(query, output)
    assert 'compile_error' not in lines, _msg(query, output)
    return output


def assert_legacy_retry(output, fallback_marker, query):
    _, found, retry_output = output.partition(fallback_marker)
    assert found, _msg(query, output)
    assert 'YqlTransformer:' in retry_output, _msg(query, output)
    return retry_output


def assert_yt_legacy_retry_ok(query, fallback_marker, *, env=None):
    result = run_replay(YT_BINARY, query, '--log-level', 'TRACE', env=env)
    output = result.stdout
    assert result.returncode == 0, _msg(query, output)
    retry_output = assert_legacy_retry(output, fallback_marker, query)
    assert 'unspecified' in retry_output.splitlines(), _msg(query, output)
    return output, retry_output


def assert_guc_on_retry_dump(output, query):
    """Last Replay GUC dump (legacy retry) still has all three GUC maps."""
    dumps = guc_dump_bodies(output)
    assert len(dumps) >= 2, _msg(query, output)
    actual = parse_guc_dump(dumps[-1])
    expected = GUC_SETTINGS['guc_settings']
    for key in ('settings', 'session_settings', 'rollback_settings'):
        assert actual.get(key) == expected[key], _msg(
            query, f'{key} mismatch on retry dump:\n{dumps[-1]}',
        )


def assert_local_sql_compile_error(query):
    result = run_replay(LOCAL_BINARY, query)
    output = result.stdout
    assert result.returncode == 1, _msg(query, output)
    assert 'Failed to compile query:' in output, _msg(query, output)
    assert 'Failed queries: 1' in output.splitlines(), _msg(query, output)
    return output


def assert_yt_sql_compile_error(query, *options):
    result = run_replay(YT_BINARY, query, *options)
    output = result.stdout
    assert result.returncode == 0, _msg(query, output)
    lines = output.splitlines()
    assert 'compile_error' in lines, _msg(query, output)
    assert 'unspecified' not in lines, _msg(query, output)
    return output


def assert_compile_ok(kind, query):
    if kind == 'local':
        return assert_local_compile_ok(query)
    return assert_yt_ok(query, '--log-level', 'ERROR')


def assert_plan_ok(kind, query):
    if kind == 'local':
        return assert_local_plan_ok(query)
    return assert_yt_ok(query, '--log-level', 'ERROR')


def assert_sql_compile_error(kind, query):
    if kind == 'local':
        return assert_local_sql_compile_error(query)
    return assert_yt_sql_compile_error(query, '--log-level', 'ERROR')


def assert_retry_ok(kind, query, fallback_marker, *, env=None):
    if kind == 'local':
        return assert_local_retry_ok(query)
    output, _ = assert_yt_legacy_retry_ok(query, fallback_marker, env=env)
    return output


def assert_no_guc_dump(kind, query):
    """Dump flag absent: compile ok, no Replay GUC line, no fixture identities."""
    if kind == 'local':
        output = assert_local_compile_ok(query)
    else:
        output = assert_yt_ok(query, '--log-level', 'ERROR')
    assert REPLAY_GUC_MARKER not in output, _msg(query, output)
    for marker in GUC_MARKER_USERS:
        assert marker not in output, _msg(query, output)
    return output
