"""Basic Query Replay CLI scenarios: happy path and compile errors."""

import subprocess

import pytest
import yatest.common
from ydb.core.protos import kqp_pb2, kqp_replay_pb2

from helpers import (
    KINDS,
    YT_BINARY,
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
        result = subprocess.run(
            [yatest.common.binary_path(YT_BINARY), '--query', str(capture)],
            cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60,
        )
        assert result.returncode == 0, result.stdout
        assert 'unspecified' in result.stdout.splitlines(), result.stdout
