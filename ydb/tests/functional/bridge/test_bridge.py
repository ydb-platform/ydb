# -*- coding: utf-8 -*-
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, call

import grpc
import pytest
import ydb

from common import BridgeKiKiMRTest, kv_readable, kv_works

from ydb.public.api.protos.draft import ydb_bridge_pb2 as bridge
from ydb.public.api.protos.ydb_bridge_common_pb2 import PileState
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.clients.kikimr_http_client import SwaggerClient
from ydb.tests.library.clients.kikimr_keyvalue_client import keyvalue_client_factory
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.harness import daemon
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.kv.helpers import create_kv_tablets_and_wait_for_start


@pytest.mark.parametrize("pile_name, error", [
    (None, "Bridge pile is missing for node 1"),
    ("unknown", "Bridge pile 'unknown' for node 1 is missing from bridge_config.piles"),
])
def test_invalid_static_node_pile_at_startup(tmp_path, pile_name, error):
    config = KikimrConfigGenerator(nodes=1, bridge_config={"piles": [{"name": "a"}, {"name": "b"}]})
    if pile_name is not None:
        config.yaml_config["nameservice_config"]["node"][0]["walle_location"]["bridge_pile_name"] = pile_name
    config.write_proto_configs(tmp_path)
    result = subprocess.run(
        [config.get_binary_path(0), "server", "--node=1", "--yaml-config", str(tmp_path / "config.yaml")],
        capture_output=True, text=True, timeout=60, cwd=tmp_path,
    )
    assert result.returncode == 1, result.stderr
    assert f"Error: {error}" in result.stderr, result.stderr
    assert "hosts[].location.bridge_pile_name" in result.stderr


@pytest.fixture
def startup_bridge_failover(tmp_path):
    # Omit the static node's pile so MainRun fails before distconf starts.
    config = KikimrConfigGenerator(nodes=1, bridge_config={"piles": [{"name": "a"}, {"name": "b"}]})
    config.write_proto_configs(tmp_path)
    attempt_file = tmp_path / "failover-attempt"

    def run(overrides=None):
        options = {
            "bridge-failover-pile": "a",
            "bridge-failover-new-primary": "b",
            "bridge-failover-expected-generation": "42",
            "bridge-failover-attempt-file": str(attempt_file),
        }
        options.update(overrides or {})
        return subprocess.run(
            [config.get_binary_path(0), "server", "--node=1", "--yaml-config", str(tmp_path / "config.yaml")]
            + [f"--{name}={value}" for name, value in options.items() if value is not None],
            capture_output=True, text=True, timeout=60, cwd=tmp_path,
        )

    return run, attempt_file


@pytest.mark.parametrize("overrides, error", [
    ({"bridge-failover-attempt-file": None}, "Specify --bridge-failover-pile"),
    ({"bridge-failover-new-primary": "a"}, "The failed pile and the new primary must differ"),
    ({"node-broker-port": "1234"}, "Startup bridge failover requires a static storage node"),
    ({"bridge-failover-expected-generation": "-1"}, "Invalid --bridge-failover-expected-generation"),
    ({"bridge-failover-attempt-file": "relative"}, "--bridge-failover-attempt-file requires an absolute path"),
])
def test_invalid_startup_bridge_failover_options(startup_bridge_failover, overrides, error):
    run, attempt_file = startup_bridge_failover
    result = run(overrides)
    assert result.returncode == 1, result.stderr
    assert error in result.stderr
    assert not attempt_file.exists()


def test_startup_bridge_failover_attempt_file_prevents_replay(startup_bridge_failover):
    run, attempt_file = startup_bridge_failover
    for restarting in (False, True):
        result = run()
        assert result.returncode == 1, result.stderr
        assert "Bridge pile is missing for node 1" in result.stderr
        assert attempt_file.is_file()
        assert ("Startup bridge failover skipped. Attempt file already exists" in result.stderr) == restarting


@pytest.mark.parametrize("first_status", [None, StatusIds.UNAVAILABLE, StatusIds.INTERNAL_ERROR])
def test_failover_aborted_requires_ambiguous_write(first_status):
    client, survivor = Mock(), Mock()
    updates = [PileState(pile_name="r1", state=PileState.DISCONNECTED), PileState(pile_name="r2", state=PileState.PRIMARY)]
    statuses = [StatusIds.ABORTED] if first_status is None else [first_status, StatusIds.ABORTED]
    client.update_cluster_state.side_effect = [bridge.UpdateClusterStateResponse(operation={"status": s}) for s in statuses]

    def state_at(generation, piles):
        reply = bridge.GetClusterStateResponse(operation={"status": StatusIds.SUCCESS})
        reply.operation.result.Pack(bridge.GetClusterStateResult(generation=generation, pile_states=piles))
        return reply

    if first_status == StatusIds.INTERNAL_ERROR:
        initial = [PileState(pile_name="r1", state=PileState.PRIMARY), PileState(pile_name="r2", state=PileState.SYNCHRONIZED)]
        survivor.get_cluster_state.side_effect = [state_at(1, initial), state_at(2, updates)]
        BridgeKiKiMRTest().update_and_confirm_failover(client, survivor, updates, 1)
        assert survivor.get_cluster_state.call_count == 2
    else:
        survivor.get_cluster_state.return_value = state_at(2, updates)
        with pytest.raises(AssertionError):
            BridgeKiKiMRTest().update_and_confirm_failover(client, survivor, updates, 1)
        survivor.get_cluster_state.assert_not_called()
    assert client.update_cluster_state.call_args_list == [call(updates, expected_generation=1)] * len(statuses)


class TestStartupBridgeFailover(BridgeKiKiMRTest):
    erasure = Erasure.NONE
    nodes_count = 6
    additional_log_configs = {"BS_NODE": LogLevels.NOTICE}

    def test_promotes_once_and_preserves_acknowledged_write(self, tmp_path):
        healthy = {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED}
        generation = self.get_cluster_state_and_check(self.bridge_client, healthy).generation
        primary = self.pile_nodes["r1"][0]
        path = "/Root/startup_failover"
        with closing(keyvalue_client_factory(primary.host, primary.port, cluster=self.cluster)) as kv:
            tablets = create_kv_tablets_and_wait_for_start(
                self.cluster.client, kv, SwaggerClient(primary.host, primary.mon_port), 1, path,
            )
            assert wait_for(lambda: kv_works(kv, path, tablets, "before-failover"), timeout_seconds=120)

        def start_with_attempt(node, attempt_file):
            node.update_command(node.command + [
                "--bridge-failover-pile=r1", "--bridge-failover-new-primary=r2",
                f"--bridge-failover-expected-generation={generation}",
                f"--bridge-failover-attempt-file={attempt_file}",
            ])
            daemon.Daemon.start(node)

        def wait_for_log(path, *messages):
            log = Path(path)

            def found():
                contents = log.read_text(errors="replace")
                return any(message in contents for message in messages)

            assert wait_for(found, timeout_seconds=120), (messages, log)

        with ThreadPoolExecutor(max_workers=self.nodes_count) as executor:
            list(executor.map(daemon.Daemon.kill, self.cluster.nodes.values()))

        replay, peer, fresh = self.pile_nodes["r2"]
        used_marker = tmp_path / "first-attempt"
        start_with_attempt(replay, used_marker)
        wait_for_log(replay.ydbd_log_file_path, "Startup bridge failover requested")
        assert used_marker.is_file()
        daemon.Daemon.kill(replay)  # The other surviving nodes are still down, so the first attempt cannot commit.

        start_with_attempt(replay, used_marker)
        wait_for_log(replay.stderr_file_name, "Startup bridge failover skipped. Attempt file already exists")
        peer.start()
        start_with_attempt(fresh, tmp_path / "fresh-attempt")
        wait_for_log(fresh.ydbd_log_file_path, "Startup bridge failover succeeded", "Startup bridge failover already applied")

        def promotion_visible():
            try:
                state = self.secondary_bridge_client.get_cluster_state_result()
            except grpc.RpcError as error:
                if error.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                    return False
                raise
            if state is None or state.generation == generation:
                return False
            assert state.generation == generation + 1
            self.check_states(state, {"r1": PileState.DISCONNECTED, "r2": PileState.PRIMARY})
            return True

        assert wait_for(promotion_visible, timeout_seconds=120)
        assert "Startup bridge failover requested" not in Path(replay.ydbd_log_file_path).read_text(errors="replace")
        with closing(keyvalue_client_factory(replay.host, replay.port, cluster=self.cluster)) as kv:
            assert wait_for(lambda: kv_readable(kv, path, tablets, "before-failover"), timeout_seconds=120)


class TestBridgeBasic(BridgeKiKiMRTest):

    def test_primary_pile_full_restart_recovers_system_tablets(self):
        primary_nodes = self.pile_nodes["r1"]
        with ThreadPoolExecutor(max_workers=len(primary_nodes)) as executor:
            list(executor.map(daemon.Daemon.kill, primary_nodes))
        assert all(not node.is_alive() for node in primary_nodes)

        with ThreadPoolExecutor(max_workers=len(primary_nodes)) as executor:
            list(executor.map(lambda node: node.start(), primary_nodes))

        node = primary_nodes[0]
        deadline = time.monotonic() + 120
        last_error = None
        while time.monotonic() < deadline:
            driver = ydb.Driver(ydb.DriverConfig(
                endpoint=f"grpc://{node.endpoint}", database="/Root", disable_discovery=True,
            ))
            pool = ydb.SessionPool(driver, size=1)
            try:
                pool.retry_operation_sync(
                    lambda session: session.execute_scheme(
                        "CREATE TABLE IF NOT EXISTS `/Root/after_primary_restart` (id Uint64, PRIMARY KEY(id));",
                        settings=ydb.BaseRequestSettings().with_timeout(10),
                    ),
                    retry_settings=ydb.RetrySettings(max_retries=0, get_session_client_timeout=5),
                )
                return
            except (grpc.RpcError, ydb.Error, ydb.SessionPoolEmpty) as error:
                last_error = error
                time.sleep(0.5)
            finally:
                pool.stop()
                self.stop_driver(driver)
        raise AssertionError("system tablets did not recover after the PRIMARY pile restart") from last_error

    def test_update_and_get_cluster_state(self):
        initial_result = self.get_cluster_state(self.bridge_client)
        self.check_states(initial_result, {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED})

        updates = [
            PileState(pile_name="r2", state=PileState.PROMOTED),
        ]
        self.update_cluster_state(self.bridge_client, updates)
        self.wait_for_cluster_state_any(
            self.bridge_client,
            [
                {"r1": PileState.PRIMARY, "r2": PileState.PROMOTED},
                {"r1": PileState.SYNCHRONIZED, "r2": PileState.PRIMARY},
            ],
        )

    def test_failover(self):
        initial_result = self.get_cluster_state(self.bridge_client)
        self.check_states(initial_result, {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED})

        updates = [
            PileState(pile_name="r1", state=PileState.DISCONNECTED),
            PileState(pile_name="r2", state=PileState.PRIMARY),
        ]
        self.update_and_confirm_failover(
            self.bridge_client, self.secondary_bridge_client, updates, expected_generation=initial_result.generation,
        )

    def test_takedown(self):
        initial_result = self.get_cluster_state(self.bridge_client)
        self.check_states(initial_result, {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED})
        updates = [
            PileState(pile_name="r2", state=PileState.SUSPENDED),
        ]
        self.update_cluster_state(self.bridge_client, updates)
        self.wait_for_cluster_state(self.bridge_client, {"r1": PileState.PRIMARY, "r2": PileState.DISCONNECTED})

    def test_rejoin(self):
        initial_result = self.get_cluster_state(self.bridge_client)
        self.check_states(initial_result, {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED})
        updates = [
            PileState(pile_name="r2", state=PileState.SUSPENDED),
        ]
        self.update_cluster_state(self.bridge_client, updates)
        self.wait_for_cluster_state(self.bridge_client, {"r1": PileState.PRIMARY, "r2": PileState.DISCONNECTED})
        updates = [
            PileState(pile_name="r2", state=PileState.NOT_SYNCHRONIZED),
        ]
        self.update_cluster_state(self.bridge_client, updates)
        # resynchronization of every group takes a while on a loaded machine
        self.wait_for_cluster_state(self.bridge_client, {"r1": PileState.PRIMARY, "r2": PileState.SYNCHRONIZED}, timeout_seconds=300)


class TestBridgeValidation(BridgeKiKiMRTest):

    @pytest.mark.parametrize(
        "updates, test_name",
        [
            (
                [],
                "no_updates"
            ),
            (
                [
                    PileState(pile_name="r1", state=PileState.PRIMARY),
                    PileState(pile_name="r2", state=PileState.PRIMARY),
                ],
                "multiple_primary_piles_in_request"
            ),
            (
                [
                    PileState(pile_name="r1", state=PileState.SYNCHRONIZED),
                ],
                "no_primary_pile_in_result"
            ),
            (
                [
                    PileState(pile_name="r1", state=PileState.SYNCHRONIZED),
                    PileState(pile_name="r1", state=PileState.PRIMARY),
                ],
                "duplicate_pile_update"
            ),
            (
                [
                    PileState(pile_name="r3", state=PileState.PRIMARY),
                ],
                "invalid_pile_name"
            ),
        ]
    )
    def test_invalid_updates(self, updates, test_name):
        self.logger.info(f"Running validation test: {test_name}")
        self.update_cluster_state(self.bridge_client, updates, StatusIds.BAD_REQUEST)
