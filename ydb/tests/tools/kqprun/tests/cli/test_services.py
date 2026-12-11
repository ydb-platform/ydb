from contextlib import contextmanager
from html.parser import HTMLParser
import json
import subprocess
import time
import urllib.request

import grpc
from library.python.port_manager import PortManager
import yaml

from ydb.public.api.grpc import ydb_keyvalue_v1_pb2_grpc, ydb_keyvalue_v2_pb2_grpc, ydb_table_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_dynamic_config_v1_pb2_grpc
from ydb.public.api.protos import ydb_keyvalue_pb2, ydb_status_codes_pb2, ydb_table_pb2
from ydb.public.api.protos.draft import ydb_dynamic_config_pb2
from ydb.tests.tools.kqprun.tests.cli.cli_fixture import KqpRunTest


class ControlBoardInputs(HTMLParser):
    def __init__(self):
        super().__init__()
        self.values = {}

    def handle_starttag(self, tag, attrs):
        if tag == "input":
            attributes = dict(attrs)
            self.values[attributes.get("name")] = attributes.get("value")


class TestServices(KqpRunTest):
    @contextmanager
    def running(self, *args):
        console = self.root / "console.log"
        with console.open(mode="w") as stream:
            process = subprocess.Popen(self.command(*args), cwd=self.root, stdout=stream, stderr=subprocess.STDOUT)
        try:
            yield process
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def wait_for_output(self, process, message):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            output = (self.root / "console.log").read_text(errors="replace")
            if message in output:
                return output
            self.assertIsNone(process.poll(), output[-6000:])
            time.sleep(0.1)
        self.fail(f"Timed out waiting for {message!r}: {output[-6000:]}")

    @contextmanager
    def daemon(self, *args):
        with self.running(*args, "--hold") as process:
            yield self.wait_for_output(process, "Initialization finished")

    def main_config(self, port):
        with grpc.insecure_channel(f"localhost:{port}") as channel:
            stub = ydb_dynamic_config_v1_pb2_grpc.DynamicConfigServiceStub(channel)
            operation = stub.GetConfig(ydb_dynamic_config_pb2.GetConfigRequest(), timeout=10).operation
        self.assertEqual(operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(operation.issues))
        result = ydb_dynamic_config_pb2.GetConfigResult()
        self.assertTrue(operation.result.Unpack(result))
        for identity, config in zip(result.identity, result.config):
            if identity.WhichOneof("type") == "cluster":
                return identity, yaml.safe_load(config)["config"] if config else None
        self.fail(f"Console returned no cluster config: {result.identity}")

    def test_storage_restart_replaces_config_and_preserves_data(self):
        (self.root / "create.sql").write_text("CREATE TABLE sentinel (id Int32, PRIMARY KEY(id))")
        previous_version = 0
        with PortManager() as ports:
            port = ports.get_port()
            for enabled in (True, False, None):
                with self.subTest(enabled=enabled):
                    config = self.root / "app.yaml"
                    table_config = {"compile_timeout_ms": 60000}
                    if enabled is not None:
                        table_config.update(enable_new_rbo=enabled, enable_fallback_to_yql_optimizer=enabled)
                    config.write_text(yaml.safe_dump({"table_service_config": table_config}))
                    args = [
                        "-c",
                        config,
                        "-S",
                        "storage",
                        "-N",
                        "1:1",
                        "--grpc",
                        port,
                        "--monitoring",
                        "--continue-after-fail",
                    ]
                    if enabled is True:
                        args += ["-s", "create.sql", "--sql", "UPSERT INTO sentinel (id) VALUES (617)"]
                    args += [
                        "--sql",
                        "SELECT * FROM missing_cli_table",
                        "--sql",
                        "SELECT id FROM sentinel",
                        "--result-file",
                        "rows",
                    ]
                    with self.daemon(*args) as output:
                        self.assertIn("missing_cli_table", output)
                        if enabled is not None:
                            self.assertEqual("Compilation with the new RBO failed" in output, enabled, output[-6000:])
                        self.assertEqual(json.loads((self.root / "rows").read_text()), {"id": 617})
                        identity, stored = self.main_config(port)
                        self.assertGreater(identity.version, previous_version)
                        previous_version = identity.version
                        self.assertEqual(stored["table_service_config"].get("enable_new_rbo"), enabled)
                        self.assertEqual(
                            stored["table_service_config"].get("enable_fallback_to_yql_optimizer"), enabled
                        )

    def test_existing_storage_without_managed_config(self):
        with PortManager() as ports:
            port = ports.get_port()
            args = ["-S", "storage", "--grpc", port]
            with self.daemon(
                *args,
                "--sql",
                "CREATE TABLE sentinel (id Int32, PRIMARY KEY(id))",
                "--sql",
                "UPSERT INTO sentinel (id) VALUES (617)",
            ):
                identity, _ = self.main_config(port)
                with grpc.insecure_channel(f"localhost:{port}") as channel:
                    stub = ydb_dynamic_config_v1_pb2_grpc.DynamicConfigServiceStub(channel)
                    dropped = stub.DropConfig(ydb_dynamic_config_pb2.DropConfigRequest(identity=identity), timeout=10)
                    self.assertEqual(dropped.operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(dropped))
                empty_identity, config = self.main_config(port)
                self.assertEqual(empty_identity.version, 0)
                self.assertIsNone(config)
            self.config.write_text("TableServiceConfig { EnableNewRBO: false }")
            with self.daemon(*args, "--sql", "SELECT id FROM sentinel", "--result-file", "rows"):
                identity, stored = self.main_config(port)
                self.assertEqual(identity.version, 1)
                self.assertIs(stored["table_service_config"]["enable_new_rbo"], False)
                self.assertEqual(json.loads((self.root / "rows").read_text()), {"id": 617})

    def test_retry_resumes_query_after_table_is_created(self):
        with PortManager() as ports:
            port = ports.get_port()
            with self.running(
                "--grpc",
                port,
                "--sql",
                "SELECT COUNT(*) AS n FROM pending",
                "--retry",
                "SCHEME_ERROR",
                "--result-file",
                "rows",
            ) as process:
                self.wait_for_output(process, "Retrying query execution")
                with grpc.insecure_channel(f"localhost:{port}") as channel:
                    table = ydb_table_v1_pb2_grpc.TableServiceStub(channel)
                    metadata = (("x-ydb-database", "/Root"),)
                    session = table.CreateSession(ydb_table_pb2.CreateSessionRequest(), timeout=10, metadata=metadata)
                    self.assertEqual(session.operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(session))
                    result = ydb_table_pb2.CreateSessionResult()
                    self.assertTrue(session.operation.result.Unpack(result))
                    create = table.ExecuteSchemeQuery(
                        ydb_table_pb2.ExecuteSchemeQueryRequest(
                            session_id=result.session_id, yql_text="CREATE TABLE pending (id Int32, PRIMARY KEY(id))"
                        ),
                        timeout=10,
                        metadata=metadata,
                    )
                    self.assertEqual(create.operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(create))
                self.assertEqual(process.wait(timeout=30), 0, (self.root / "console.log").read_text()[-6000:])
            self.assertEqual(int(json.loads((self.root / "rows").read_text())["n"]), 0)

    def test_manually_registered_services_on_root_and_tenant_nodes(self):
        expected = {
            "REPLICATION_SERVICE",
            "CDC_AGGREGATOR_SERVICE",
            "FEATURE_FLAGS_CONFIGURATOR",
            "GRPC_PROXY",
            "IMMEDITE_CONTROLS_CONFIGURATOR",
            "NKikimr::NGRpcProxy::V1::TPQReadService",
            "NKikimr::NGRpcProxy::V1::TPQWriteService",
        }
        with PortManager() as ports:
            monitoring = ports.get_port_range(start_port=0, count=2)
            with self.daemon("--monitoring", monitoring, "--dedicated", "tenant:1"):
                for port in (monitoring, monitoring + 1):
                    url = f"http://localhost:{port}/counters/counters=utils/json"
                    deadline = time.monotonic() + 35
                    while time.monotonic() < deadline:
                        with urllib.request.urlopen(url, timeout=5) as response:
                            sensors = json.load(response)["sensors"]
                        alive = {
                            sensor["labels"].get("activity")
                            for sensor in sensors
                            if sensor["labels"].get("sensor") == "ActorsAliveByActivity" and sensor["value"] > 0
                        }
                        if expected <= alive:
                            break
                        time.sleep(0.2)
                    self.assertFalse(expected - alive, f"Missing services on port {port}: {expected - alive}")

    def test_keyvalue_grpc_services(self):
        with PortManager() as ports:
            port = ports.get_port()
            with self.daemon("--grpc", port), grpc.insecure_channel(f"localhost:{port}") as channel:
                v1 = ydb_keyvalue_v1_pb2_grpc.KeyValueServiceStub(channel)
                v2 = ydb_keyvalue_v2_pb2_grpc.KeyValueServiceStub(channel)
                create = ydb_keyvalue_pb2.CreateVolumeRequest(path="/Root/cli_kv", partition_count=1)
                for _ in range(3):
                    create.storage_config.channel.add(media="test")
                metadata = (("x-ydb-database", "/Root"),)
                operation = v1.CreateVolume(create, timeout=20, metadata=metadata).operation
                self.assertEqual(operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(operation.issues))
                lock = v2.AcquireLock(
                    ydb_keyvalue_pb2.AcquireLockRequest(path=create.path, partition_id=0), timeout=20, metadata=metadata
                )
                self.assertEqual(lock.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(lock.issues))
                self.assertGreater(lock.lock_generation, 0)

    def test_live_control_update_reaches_each_node(self):
        with PortManager() as ports:
            grpc_port = ports.get_port_range(start_port=0, count=2)
            monitoring = ports.get_port_range(start_port=0, count=2)
            with self.daemon("--grpc", grpc_port, "--monitoring", monitoring, "--dedicated", "tenant"):
                identity, stored = self.main_config(grpc_port)
                stored["immediate_controls_config"] = {"data_shard_controls": {"max_tx_in_fly": 6123}}
                document = {
                    "metadata": {"kind": "MainConfig", "cluster": identity.cluster, "version": identity.version},
                    "config": stored,
                    "allowed_labels": {},
                    "selector_config": [],
                }
                with grpc.insecure_channel(f"localhost:{grpc_port}") as channel:
                    stub = ydb_dynamic_config_v1_pb2_grpc.DynamicConfigServiceStub(channel)
                    updated = stub.ReplaceConfig(
                        ydb_dynamic_config_pb2.ReplaceConfigRequest(config=yaml.safe_dump(document)),
                        timeout=10,
                    )
                    self.assertEqual(updated.operation.status, ydb_status_codes_pb2.StatusIds.SUCCESS, str(updated))
                for port in (monitoring, monitoring + 1):
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        board = ControlBoardInputs()
                        with urllib.request.urlopen(f"http://localhost:{port}/actors/icb", timeout=5) as response:
                            board.feed(response.read().decode())
                        value = board.values.get("DataShardControls.MaxTxInFly")
                        if value == "6123":
                            break
                        time.sleep(0.2)
                    self.assertEqual(value, "6123", f"Control on node at port {port}")
