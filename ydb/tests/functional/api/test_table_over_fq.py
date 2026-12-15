import grpc

from ydb.public.api.grpc.ydb_table_v1_pb2_grpc import TableServiceStub
from ydb.public.api.protos import ydb_table_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR


def test_delete_session():
    config = KikimrConfigGenerator()
    # The yq endpoint registers Table-over-FQ only without regular Table and Scheme services.
    # Keep legacy for cluster initialization.
    config.yaml_config["grpc_config"]["services"] = ["legacy", "yq"]
    cluster = KiKiMR(config)
    cluster.start()
    try:
        node = cluster.nodes[1]
        with grpc.insecure_channel(f"{node.host}:{node.port}") as channel:
            table = TableServiceStub(channel)
            created = table.CreateSession(ydb_table_pb2.CreateSessionRequest(), timeout=10).operation
            assert created.status == StatusIds.SUCCESS, created
            result = ydb_table_pb2.CreateSessionResult()
            assert created.result.Unpack(result), created
            assert result.session_id == "fake-session-id"

            deleted = table.DeleteSession(
                ydb_table_pb2.DeleteSessionRequest(session_id=result.session_id),
                timeout=10,
            ).operation
            assert deleted.status == StatusIds.SUCCESS, deleted
            assert not deleted.HasField("result"), deleted

            rejected = table.DeleteSession(
                ydb_table_pb2.DeleteSessionRequest(session_id="unknown-session-id"),
                timeout=10,
            ).operation
            assert rejected.status == StatusIds.BAD_REQUEST, rejected
    finally:
        cluster.stop()
