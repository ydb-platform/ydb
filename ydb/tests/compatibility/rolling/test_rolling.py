# -*- coding: utf-8 -*-
import copy
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import grpc
import pytest
import requests

import yatest

from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture
from ydb.tests.library.compatibility import fixtures as compatibility
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.oss.ydb_sdk_import import ydb


class TestRolling(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (25, 1):
            pytest.skip("Only available since 25-1, because of enable_column_store flag")

        yield from self.setup_cluster(
            extra_feature_flags=["enable_column_store"],
            column_shard_config={
                "disabled_on_scheme_shard": False,
            },
        )

    @pytest.mark.parametrize("store_type", ["row", "column"])
    def test_kv(self, store_type):
        init_command_prefix = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database=/Root",
            "workload",
            "kv",
            "init",
            "--min-partitions",
            "10",
            "--partition-size",
            "10",
            "--auto-partition",
            "0",
            "--init-upserts",
            "0",
            "--cols",
            "5",
            "--int-cols",
            "2",
            "--key-cols",
            "3",
        ]

        run_command_prefix = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database=/Root",
            "workload",
            "kv",
            "run",
            "mixed",
            "--seconds",
            "10000000",  # infinity
            "--threads",
            "10",
            "--cols",
            "5",
            "--len",
            "200",
            "--int-cols",
            "2",
            "--key-cols",
            "3",
        ]

        init_command = init_command_prefix
        init_command.extend(
            [
                "--path",
                store_type,
                "--store",
                store_type,
            ]
        )
        run_command = run_command_prefix
        run_command.extend(
            [
                "--path",
                store_type,
            ]
        )
        yatest.common.execute(init_command, wait=True)
        run = yatest.common.execute(run_command, wait=False)

        for _ in self.roll():
            time.sleep(5)

        run.kill()


class TestIamDelegationRolling(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(
        autouse=True, params=[compatibility.inter_stable_binary_path],
        ids=[f"rolling_{compatibility.inter_stable_name}_to_current"],
    )
    def base_setup(self, request, tmp_path):
        if not compatibility.inter_stable_name.startswith("stable-"):
            pytest.skip("IAM delegation rollout requires a stable starting release")
        source_binary = "ydb/apps/ydbd/ydbd"
        if os.getenv("YDB_DRIVER_BINARY") != source_binary:
            if compatibility.current_name != "current":
                pytest.skip("Set YDB_COMPAT_TARGET_REF=current for the IAM rollout with a custom driver")
            # The compatibility target bundles ydbd from this checkout even with a prebuilt driver.
            source_binary = "ydb/tests/library/compatibility/binaries/ydbd-target"
        self.all_binary_paths = [request.param, yatest.common.binary_path(source_binary)]
        self.positional_config = tmp_path / "startup.pb.txt"
        self.positional_config.write_text("ChannelProfileConfig {}\n")
        yield from self.setup_cluster(
            nodes=3, erasure=Erasure.NONE, separate_node_configs=True,
            positional_config_path=str(self.positional_config),
        )

    def _wait_for_readiness(self, *, probe_data=True):
        super()._wait_for_readiness(probe_data=probe_data)
        # An SDK session can succeed through a peer while a restarted node is still down.
        for node in self.cluster.nodes.values():
            with grpc.insecure_channel(node.endpoint) as channel:
                grpc.channel_ready_future(channel).result(timeout=60)

    @staticmethod
    def service_started(log_path, endpoint=b""):
        with log_path.open("rb") as log:
            return any(b"Delegation service started" in line and endpoint in line for line in log)

    def test_iam_startup_config(self):
        nodes = self.cluster.nodes
        original = nodes[1].read_node_config()
        original_proto = self.positional_config.read_bytes()
        steps = self.roll()
        next(steps)  # All nodes on the previous version, reading both original files.
        for node in nodes.values():
            next(steps)
            assert node.binary_path == self.all_binary_paths[1]

        # Every reader now supports IamConfig. Nodes 2 and 3 use the positional
        # protobuf, and node 1 overrides its endpoint with explicit YAML.
        self.positional_config.write_text(
            'IamConfig { SystemTokenName: "offline-test" ServiceControlEndpoint: "127.0.0.1:1" EnableSsl: false }\n'
            'ReplicationConfig { IamServiceControl { ServiceId: "ydb" MicroserviceId: "data-plane" '
            'ResourceType: "resource-manager.cloud" } }\n'
        )
        config = copy.deepcopy(original)
        config.setdefault("auth_config", {}).setdefault("token_manager", {})["enable"] = True
        config["log_config"]["entry"].append({"component": "IAM_DELEGATION", "level": int(LogLevels.INFO)})
        yaml_iam = {
            "service_control_endpoint": "127.0.0.1:2",
            "system_token_name": "offline-test",
            "enable_ssl": False,
        }
        inactive_logs = []
        for phase, enabled in (("staged", False), ("enabled", True), ("disabled", False)):
            config["feature_flags"]["enable_iam_delegation_secrets"] = enabled
            self.cluster.overwrite_configs(config)
            self.cluster.overwrite_configs(dict(config, iam_config=yaml_iam), node_ids=[1])
            for node in nodes.values():
                self.stop_driver()
                node.stop()
                node.set_log_file_prefix(f"logfile_iam_{phase}_")
                node.start()
                self._wait_for_readiness()
                log_path = Path(node.ydbd_log_file_path)
                if enabled:
                    endpoint = b"127.0.0.1:2" if node.node_id == 1 else b"127.0.0.1:1"
                    assert wait_for(
                        lambda: self.service_started(log_path, endpoint),
                        timeout_seconds=30,
                    ), f"Missing IAM service startup with {endpoint!r} in {log_path}"
                else:
                    inactive_logs.append(log_path)

        self.cluster.overwrite_configs(original)
        self.positional_config.write_bytes(original_proto)
        for node in nodes.values():
            next(steps)
            assert node.binary_path == self.all_binary_paths[0]
        # All staged and disabled processes have exited and flushed their logs.
        for log_path in inactive_logs:
            assert not self.service_started(log_path), log_path


class TestReplicationForceDropRolling(compatibility.RollingDowngradeAndUpgradeFixture):
    @pytest.fixture(autouse=True)
    def base_setup(self):
        if compatibility.current_name != "current":
            pytest.skip("FORCE DROP requires YDB_COMPAT_TARGET_REF=current")
        self.all_binary_paths = [
            compatibility.current_binary_path,
            yatest.common.get_param("force_drop_previous_binary", compatibility.inter_stable_binary_path),
        ]

    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(nodes=3, erasure=Erasure.NONE)

    def scheme(self, query):
        with ydb.SessionPool(self.driver) as pool:
            with pool.checkout() as session:
                session.execute_scheme(query, settings=ydb.BaseRequestSettings().with_timeout(30))

    def describe(self, name):
        response = requests.get(
            f"http://localhost:{self.cluster.nodes[1].mon_port}/viewer/json/describe",
            params={"database": "/Root", "path": f"/Root/{name}", "enums": "true"}, timeout=10,
        )
        response.raise_for_status()
        return response.json()

    def existing_names(self):
        return {entry.name for entry in self.driver.scheme_client.list_directory("/Root").children}

    def wait_state(self, name, state):
        deadline = time.monotonic() + 60
        description = None
        while time.monotonic() < deadline:
            response = requests.get(
                f"http://localhost:{self.cluster.nodes[1].mon_port}/viewer/json/describe_replication",
                params={"database": "/Root", "path": f"/Root/{name}"}, timeout=10,
            )
            response.raise_for_status()
            description = response.json()
            if state in description:
                return
            time.sleep(0.2)
        pytest.fail(f"{name} did not reach {state}: {description}")

    @staticmethod
    def identity(description):
        entry = description["PathDescription"]["Self"]
        return entry["SchemeshardId"], entry["PathId"]

    def test_completed_drop_survives_rolling_downgrade_and_upgrade(self):
        identities = {}
        for mode in ("retain", "cascade", "ordinary"):
            self.scheme(f"CREATE TABLE source_{mode} (key Uint64, PRIMARY KEY (key));")
            self.scheme(f"""
                CREATE ASYNC REPLICATION replication_{mode}
                FOR source_{mode} AS destination_{mode}
                WITH (CONNECTION_STRING = '{self.endpoint}/?database=/Root', TOKEN = 'root@builtin');
            """)
            deadline = time.monotonic() + 60
            destination, streams = None, []
            while time.monotonic() < deadline:
                if f"destination_{mode}" not in self.existing_names():
                    time.sleep(0.2)
                    continue
                destination = self.describe(f"destination_{mode}")
                streams = self.describe(f"source_{mode}").get("PathDescription", {}).get("Table", {}).get("CdcStreams", [])
                if destination.get("Status") == "StatusSuccess" and streams:
                    break
                time.sleep(0.2)
            assert destination and destination.get("Status") == "StatusSuccess" and len(streams) == 1
            identities[mode] = self.identity(destination)
            if mode == "ordinary":
                self.scheme(f"DROP ASYNC REPLICATION replication_{mode};")
                continue
            self.scheme(f"ALTER ASYNC REPLICATION replication_{mode} SET (STATE = 'PAUSED');")
            self.wait_state(f"replication_{mode}", "paused")
            self.scheme(f"""
                ALTER ASYNC REPLICATION replication_{mode} SET (
                    ENDPOINT = 'localhost:1', TOKEN_SECRET_PATH = '/Root/missing-source-secret'
                );
            """)
            self.scheme(f"ALTER ASYNC REPLICATION replication_{mode} SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');")
            self.wait_state(f"replication_{mode}", "done")
            cascade = " CASCADE" if mode == "cascade" else ""
            with ThreadPoolExecutor(max_workers=1) as executor:
                ordinary_drop = executor.submit(self.scheme, f"DROP ASYNC REPLICATION replication_{mode}{cascade};")
                deadline = time.monotonic() + 20
                drop_description = {}
                path_state = None
                while time.monotonic() < deadline:
                    assert not ordinary_drop.done()
                    drop_description = self.describe(f"replication_{mode}")
                    path_state = drop_description.get("PathDescription", {}).get("Self", {}).get("PathState")
                    if path_state == "EPathStateDrop":
                        break
                    time.sleep(0.2)
                assert path_state == "EPathStateDrop", drop_description
                assert not ordinary_drop.done()
                self.scheme(f"DROP ASYNC REPLICATION replication_{mode}{cascade} FORCE;")
                ordinary_drop.result(timeout=30)

        stages = 0
        for stage, _ in enumerate(self.roll()):
            names = self.existing_names()
            for mode in ("retain", "cascade", "ordinary"):
                assert f"replication_{mode}" not in names
                streams = self.describe(f"source_{mode}")["PathDescription"]["Table"].get("CdcStreams", [])
                assert len(streams) == (0 if mode == "ordinary" else 1)
                if mode == "cascade":
                    assert f"destination_{mode}" not in names
                else:
                    destination = self.describe(f"destination_{mode}")
                    assert self.identity(destination) == identities[mode]
                    if mode == "ordinary":
                        assert destination["PathDescription"]["Table"]["ReplicationConfig"]["Mode"] == "REPLICATION_MODE_READ_ONLY"
            with ydb.QuerySessionPool(self.driver) as pool:
                pool.execute_with_retries(f"UPSERT INTO destination_retain (key) VALUES ({stage});")
                rows = pool.execute_with_retries("SELECT key FROM destination_retain ORDER BY key;")[0].rows
                assert [row.key for row in rows] == list(range(stage + 1))
            stages += 1
        assert stages == 2 * len(self.cluster.nodes) + 1
