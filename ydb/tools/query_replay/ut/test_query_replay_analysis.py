"""Integration tests for the same analysis worker used by local and YT replay."""

import hashlib
import json
import subprocess

import pytest
import yatest.common

from ydb.core.protos import kqp_pb2, kqp_replay_pb2

from helpers import TABLE_T1, YT_BINARY, _table_dict_to_proto


def replay(tmp_path, scripts, *, sql='SELECT 1;', plan=None, options=(), expected_code=0, message=None):
    capture = tmp_path / 'capture.json'
    capture.write_bytes(message.SerializeToString() if message is not None else json.dumps({
        'query_id': 'example',
        'query_cluster': 'local',
        'query_database': '/Root',
        'query_text': sql,
        'query_plan': json.dumps(plan or {'tables': []}, indent=2),
        'table_metadata': '[]',
    }).encode())
    args = [yatest.common.binary_path(YT_BINARY), '--query', str(capture), *options]
    for name, source in scripts.items():
        path = tmp_path / f'{name} script.py'
        path.write_text(source)
        args.extend(['--analysis-script', f'{name}={path}'])
    result = subprocess.run(args, cwd=tmp_path, capture_output=True, timeout=60, text=True)
    assert result.returncode == expected_code, (result.stderr, result.stdout)
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert [row['analysis_name'] for row in rows] == list(scripts)
    for row in rows:
        assert row['query_id'] == 'example'
        assert row['duration_us'] >= 0
        source = scripts[row['analysis_name']]
        assert row['script_hash'] == hashlib.sha256(source.encode()).hexdigest().upper()
    return rows


def test_analysis_success(tmp_path):
    scripts = {
        'change': '''
import os
print("loading")
def analyze(context):
    print("diagnostic")
    context["old_plan"]["tables"].append("changed")
    context["replay_message"]["QueryType"] = "changed"
    return {"features": {"pid": os.getpid()}, "checks": [{"name": "example", "status": "fail"}]}
''',
        'inspect': '''
import os
def analyze(context):
    assert context["version"] == 1 and context["query_id"] == "example"
    assert context["replay_status"] == "success"
    assert context["replay_message"]["QueryType"] == "QUERY_TYPE_SQL_DML"
    assert context["replay_message"]["FormatVersion"] == 2
    assert "Plan" in context["new_plan"]
    return {"features": {"pid": os.getpid(), "old": context["old_plan"], "nested": [True, None, 2.5]}}
''',
    }
    change, inspect = replay(tmp_path, scripts)
    assert change['analysis_status'] == inspect['analysis_status'] == 'ok'
    assert change['checks'] == [{'name': 'example', 'status': 'fail'}]
    assert inspect['features'] == {'pid': change['features']['pid'], 'old': {'tables': []}, 'nested': [True, None, 2.5]}


def test_analysis_compile_error(tmp_path):
    both, old = replay(tmp_path, {
        'both': 'def analyze(context): raise AssertionError("should skip")',
        'old': '''
requires = ["old_plan"]
def analyze(context):
    assert context["new_plan"] is None
    assert context["replay_message"]["QueryDatabase"] == "/Root"
    return {"features": {"tables": len(context["old_plan"]["tables"])}}
''',
    }, sql='SELECT FROM;')
    assert both['replay_status'] == old['replay_status'] == 'compile_error'
    assert both['analysis_status'] == 'skipped' and 'new_plan' in both['error']
    assert old['analysis_status'] == 'ok' and old['features'] == {'tables': 0}


def test_analysis_full_mismatched_plan(tmp_path):
    plan = {
        'tables': [{'name': '/missing', 'reads': [{'type': 'FullScan'}]}],
        'padding': 'a' * 1100000,
    }
    [row] = replay(tmp_path, {'size': '''
def analyze(context):
    assert context["new_plan"]
    return {"features": {"size": len(context["old_plan"]["padding"])}}
'''}, plan=plan)
    assert row['replay_status'] == 'table_missing'
    assert row['features'] == {'size': len(plan['padding'])}


def test_analysis_invalid_results(tmp_path):
    rows = replay(tmp_path, {
        'exception': 'def analyze(ctx): raise ValueError("broken")',
        'invalid': 'def analyze(ctx): return {"checks": [{"name": "bad"}]}',
        'nan': 'def analyze(ctx): return {"features": {"value": float("nan")}}',
        'huge': 'def analyze(ctx): return {"features": {"text": "a" * 1100000}}',
        'valid': 'def analyze(ctx): return {}',
    }, expected_code=1)
    assert all(row['analysis_status'] == 'error' and row['error'] for row in rows[:-1])
    assert 'broken' in rows[0]['error']
    assert rows[-1]['analysis_status'] == 'ok'


@pytest.mark.parametrize('bad_script', ['import os; os._exit(3)', 'import time; time.sleep(60)'])
def test_analysis_worker_recovery(tmp_path, bad_script):
    bad, good = replay(tmp_path, {
        'bad': bad_script,
        'good': 'def analyze(ctx): return {"features": {"id": ctx["replay_message"]["QueryId"]}}',
    }, options=['--analysis-timeout', '3'], expected_code=1)
    assert bad['analysis_status'] == 'error'
    assert good['analysis_status'] == 'ok' and good['features']['id'] == 'example'


def test_analysis_options(tmp_path):
    script = tmp_path / 'script.py'
    script.write_text('def analyze(ctx): return {}')
    option = ['--analysis-script', f'test={script}']
    for args, error in [
        (option + option, 'Duplicate analysis name'),
        (option + ['--dst-path', '//dst'], 'distinct --analysis-dst'),
        (option + ['--dst-path', '//dst', '--analysis-dst', '//dst'], 'distinct --analysis-dst'),
        (['--analysis-script', 'bad'], 'NAME=PATH'),
    ]:
        result = subprocess.run([yatest.common.binary_path(YT_BINARY), *args], cwd=tmp_path,
                                capture_output=True, timeout=30, text=True)
        assert result.returncode != 0 and error in result.stderr, result.stderr


@pytest.mark.parametrize('omitted', [False, True])
def test_new_rbo_without_column_statistics(tmp_path, monkeypatch, omitted):
    message = kqp_replay_pb2.TQueryReplay(
        FormatVersion=2, QueryId='example', QueryCluster='local', QueryDatabase='/Root',
        QueryType=kqp_pb2.QUERY_TYPE_SQL_GENERIC_QUERY,
        QueryText=b'SELECT id FROM `/Root/t1` WHERE val = 42ul;', QueryPlan='{"tables":[]}',
    )
    message.TableMetadata.add().CopyFrom(_table_dict_to_proto(TABLE_T1))
    message.TableServiceConfig.EnableNewRBO = True
    message.TableServiceConfig.EnableFallbackOnRowTables = False
    message.TableServiceConfig.EnableFallbackToYqlOptimizer = False
    message.FeatureFlags.EnableColumnStatistics = True
    if omitted:
        message.ColumnStatisticsOmitted = True
    verification = tmp_path / 'verification.pb'
    monkeypatch.setenv('QR_VERIFY', str(verification))
    [row] = replay(tmp_path, {'inspect': '''
def analyze(context):
    msg = context["replay_message"]
    assert "ColumnStatistics" not in msg
    return {"features": {"omitted": msg.get("ColumnStatisticsOmitted", False)}}
'''}, message=message)
    assert row['replay_status'] == 'success', row
    assert row['analysis_status'] == 'ok', row
    assert row['features']['omitted'] is omitted
    output = kqp_replay_pb2.TQueryReplay.FromString(verification.read_bytes())
    assert output.TableServiceConfig.EnableNewRBO
    assert output.FeatureFlags.EnableColumnStatistics
    if omitted:
        assert output.ColumnStatisticsOmitted
        assert not output.HasField('ColumnStatistics')


def test_analysis_replay_message(tmp_path):
    message = kqp_replay_pb2.TQueryReplay(
        FormatVersion=2, QueryId='example', QueryCluster='local', QueryDatabase='/Root',
        QueryType=kqp_pb2.QUERY_TYPE_SQL_GENERIC_QUERY, QueryText=b'SELECT 1;',
        QueryPlan='{"tables":[]}', CreatedAtSeconds=1700000000, KqpEnableSpilling=False,
    )
    message.TableServiceConfig.EnableNewRBO = False
    message.ColumnStatistics.FormatVersion = 1
    message.ColumnStatistics.Tables['/Root/t'].Columns['key'].CountMinSketch = bytes(range(256))
    message.NewRboRuleFirings.add(StageName='stage', RuleName='rule')
    [row] = replay(tmp_path, {'inspect': '''
import base64
import json

def analyze(context):
    msg = context["replay_message"]
    assert msg["QueryType"] == "QUERY_TYPE_SQL_GENERIC_QUERY"
    assert base64.b64decode(msg["QueryText"]) == b"SELECT 1;"
    assert msg["CreatedAtSeconds"] == "1700000000"
    assert msg["KqpEnableSpilling"] is False
    assert msg["FeatureFlags"]["EnableColumnStatistics"] is True
    assert msg["TableServiceConfig"]["EnableNewRBO"] is False
    assert msg["NewRboRuleFirings"] == [{"StageName": "stage", "RuleName": "rule"}]
    column = msg["ColumnStatistics"]["Tables"]["/Root/t"]["Columns"]["key"]
    assert base64.b64decode(column["CountMinSketch"]) == bytes(range(256))
    assert json.loads(msg["QueryPlan"]) == context["old_plan"]
    return {"features": {"query_type": msg["QueryType"]}}
'''}, message=message, options=['--feature-flag', 'EnableColumnStatistics=true'])
    assert row['features'] == {'query_type': 'QUERY_TYPE_SQL_GENERIC_QUERY'}
