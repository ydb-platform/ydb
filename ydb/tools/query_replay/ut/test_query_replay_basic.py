"""Basic Query Replay CLI scenarios: happy path and compile errors."""

import json
import os
import subprocess

import pytest
import yatest.common
from ydb.core.protos import kqp_pb2, kqp_replay_pb2

from helpers import (
    KINDS,
    TABLE_T1,
    YT_BINARY,
    _table_dict_to_proto,
    assert_compile_ok,
    assert_sql_compile_error,
)


HAPPY_PATH = {
    'query_id': 'happy-select-1',
    'query_text': 'SELECT 1;',
}

BROKEN_SQL = {
    'query_id': 'broken-sql',
    'query_text': 'SELECT FROM;',
}


class TestQueryReplayBasic:
    @pytest.mark.parametrize('kind', KINDS)
    def test_happy_path(self, kind):
        assert_compile_ok(kind, HAPPY_PATH)

    @pytest.mark.parametrize('kind', KINDS)
    def test_compile_error_is_reported(self, kind):
        assert_sql_compile_error(kind, BROKEN_SQL)

    def test_yt_v1_json_capture(self, tmp_path):
        # Frozen v1 wire data. No current protobuf classes or replay helper defaults.
        capture = tmp_path / 'old.json'
        capture.write_text(json.dumps({
            'version': '1.0',
            'query_id': 'old-fullscan',
            'created_at': '1700000000',
            'query_type': 'QUERY_TYPE_SQL_DML',
            'query_cluster': 'local',
            'query_database': '/Root',
            'query_syntax': '1',
            'query_text': r'SELECT id, val\nFROM `/Root/t1`;',
            'query_plan': '{"tables":[{"name":"/Root/t1","reads":[{"type":"FullScan","columns":["id","val"]}]}]}',
            'table_meta_serialization_type': 1,
            'table_metadata': '["CAESBWxvY2FsGggvUm9vdC90MSoECAEQATABOAFKEgoCaWQQARoGVWludDY0IAQwAUoTCgN2YWwQAhoGVWludDY0IAQwAFICaWQ="]',
            'guc_settings': {'settings': {'ydb_database': 'Root'}},
        }))
        self._check_capture(capture)

    def test_yt_protobuf(self, tmp_path):
        replay = kqp_replay_pb2.TQueryReplay(
            FormatVersion=2,
            QueryId='binary-select',
            QueryCluster='local',
            QueryDatabase='/Root',
            QueryType=kqp_pb2.QUERY_TYPE_SQL_DML,
            QueryText=b'SELECT 1;',
            QueryPlan='{"tables":[]}',
        )
        capture = tmp_path / 'query.pb'
        capture.write_bytes(replay.SerializeToString())
        self._check_capture(capture)

    @pytest.mark.parametrize('new_rbo', [True, False])
    def test_yt_optimizer_inputs(self, tmp_path, new_rbo):
        replay = kqp_replay_pb2.TQueryReplay(
            FormatVersion=2,
            QueryId='with-statistics',
            QueryCluster='local',
            QueryDatabase='/Root',
            QueryType=kqp_pb2.QUERY_TYPE_SQL_GENERIC_QUERY,
            QueryText=b'SELECT id, val FROM `/Root/t1` WHERE val > 10ul;',
            QueryPlan='{"tables":[{"name":"/Root/t1","reads":[{"type":"FullScan","columns":["id","val"]}]}]}',
        )
        replay.TableMetadata.add().CopyFrom(_table_dict_to_proto(TABLE_T1))
        replay.FeatureFlags.EnableColumnStatistics = True
        config = replay.TableServiceConfig
        config.EnableNewRBO = new_rbo
        config.EnableFallbackOnRowTables = False
        config.EnableFallbackOnDML = False
        config.EnableFallbackToYqlOptimizer = False
        # The legacy optimizer ignores the independently versioned New RBO data.
        replay.ColumnStatistics.FormatVersion = 1 if new_rbo else 99
        column = replay.ColumnStatistics.Tables['/Root/t1'].Columns['val']
        column.Type = 'Uint64'
        column.HyperLogLog = 42.0
        capture = tmp_path / 'query.pb'
        capture.write_bytes(replay.SerializeToString())
        output = self._check_capture(capture, '--log-level', 'TRACE')
        assert ('New RBO finished, generating physical plan' in output) == new_rbo, output
        assert 'Fallback due to row table flag' not in output, output

    def test_yt_flag_overrides(self, tmp_path):
        replay = kqp_replay_pb2.TQueryReplay(
            FormatVersion=2,
            QueryId='override-flags',
            QueryCluster='local',
            QueryDatabase='/Root',
            QueryType=kqp_pb2.QUERY_TYPE_SQL_GENERIC_QUERY,
            QueryText=b'SELECT 1;',
            QueryPlan='{"tables":[]}',
            KqpEnableSpilling=False,
        )
        replay.FeatureFlags.EnableColumnStatistics = True
        replay.TableServiceConfig.EnableNewRBO = False
        replay.TableServiceConfig.EnableFallbackOnRowTables = False
        capture = tmp_path / 'query.pb'
        capture.write_bytes(replay.SerializeToString())
        output = tmp_path / 'effective.pb'
        self._check_capture(
            capture,
            '--feature-flag', 'EnableColumnStatistics=false',
            '--feature-flag', 'EnableSeparationComputeActorsFromRead=false',
            '--table-service-flag', 'EnableNewRBO=true',
            '--table-service-flag', 'SpillingServiceConfig.LocalFileConfig.Enable=true',
            env=dict(os.environ, QR_VERIFY=str(output)),
        )
        result = kqp_replay_pb2.TQueryReplay.FromString(output.read_bytes())
        assert not result.FeatureFlags.EnableColumnStatistics
        assert not result.FeatureFlags.EnableSeparationComputeActorsFromRead
        assert result.TableServiceConfig.EnableNewRBO
        assert not result.TableServiceConfig.EnableFallbackOnRowTables
        assert result.KqpEnableSpilling

    @staticmethod
    def _check_capture(capture, *options, env=None):
        result = subprocess.run(
            [yatest.common.binary_path(YT_BINARY), '--query', str(capture), *options],
            cwd=capture.parent, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60, env=env,
        )
        assert result.returncode == 0, result.stdout
        assert 'unspecified' in result.stdout.splitlines(), result.stdout
        return result.stdout
