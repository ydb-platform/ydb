import json
import logging
import time
from collections import defaultdict
from urllib.error import URLError
from urllib.request import urlopen

import pytest

from ydb.tests.library.compatibility.fixtures import (
    RollingUpgradeAndDowngradeFixture,
    inter_stable_binary_path,
    inter_stable_version,
)
from ydb.tests.library.harness.param_constants import kikimr_driver_path
from ydb.tests.oss.ydb_sdk_import import ydb


logger = logging.getLogger(__name__)

CURRENT_BINARY_PATH = kikimr_driver_path()


class TestVDiskLeaderElectionRolling(RollingUpgradeAndDowngradeFixture):
    LEADER_SENSORS = {"IsLeader", "HasQuorum", "Term", "ConnectedPeers"}
    MONITORING_TIMEOUT = 30
    MIXED_SETTLING_TIMEOUT = 12
    CURRENT_LEADER_TIMEOUT = 120

    @pytest.fixture(autouse=True, params=[[inter_stable_binary_path, CURRENT_BINARY_PATH]], ids=["rolling_stable_to_current"])
    def base_setup(self, request):
        self.all_binary_paths = request.param
        self.versions = [inter_stable_version, (float("inf"),)]

    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(separate_node_configs=True)

    def _set_leader_election(self, node, enabled):
        config = node.read_node_config()
        flags = config.setdefault("feature_flags", {})
        if enabled:
            flags["enable_vdisk_leader_election"] = True
        else:
            flags.pop("enable_vdisk_leader_election", None)
        self.cluster.overwrite_configs(config, node_ids=[node.node_id])

    def _change_node_version(self, node, binary_path, log_prefix, enable_election=False):
        if self.recreate_driver:
            self.stop_driver()
        node.stop()
        node.binary_path = binary_path
        node.set_log_file_prefix(log_prefix)
        self._set_leader_election(node, enable_election)
        node.start()
        self._wait_for_readiness()

    def setup_data(self):
        self.rows = []
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries("""
                CREATE TABLE `vdisk_leader_election` (
                    id Int64 NOT NULL,
                    value Int64 NOT NULL,
                    PRIMARY KEY (id)
                )
            """)

    def _exercise_io(self):
        row = (len(self.rows), len(self.rows) * 10)
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries(
                f"UPSERT INTO `vdisk_leader_election` (id, value) VALUES ({row[0]}, {row[1]});"
            )
            self.rows.append(row)
            result_sets = pool.execute_with_retries(
                "SELECT id, value FROM `vdisk_leader_election` ORDER BY id;"
            )
            actual = [(item["id"], item["value"]) for item in result_sets[0].rows]
            assert actual == self.rows

    def _read_leader_sensors(self, node, deadline=None):
        url = f"http://{node.host}:{node.mon_port}/counters/counters=vdisks/json"
        last_error = None
        while True:
            timeout = self.MONITORING_TIMEOUT if deadline is None else deadline - time.monotonic()
            if timeout <= 0:
                raise TimeoutError(
                    f"VDisk monitoring unavailable on node {node.node_id} ({node.binary_path}): {url}"
                ) from last_error
            try:
                with urlopen(url, timeout=timeout) as response:
                    sensors = json.load(response)["sensors"]
                break
            except URLError as error:
                if deadline is None or not isinstance(error.reason, ConnectionRefusedError) or not node.is_alive():
                    raise
                last_error = error
                time.sleep(min(0.5, max(0, deadline - time.monotonic())))

        return [
            sensor for sensor in sensors
            if sensor.get("labels", {}).get("subsystem") == "leader"
            and sensor.get("labels", {}).get("sensor") in self.LEADER_SENSORS
        ]

    def _read_leader_snapshot(self):
        snapshot = {}
        for node_id, node in self.cluster.nodes.items():
            leader_sensors = self._read_leader_sensors(node)
            if node.binary_path != CURRENT_BINARY_PATH:
                assert not leader_sensors, f"Old node {node_id} exports leader gauges: {leader_sensors}"
                continue

            vdisks = {}
            for sensor in leader_sensors:
                labels = sensor["labels"]
                key = (int(labels["group"]), int(labels["orderNumber"]))
                gauges = vdisks.setdefault(key, {})
                gauges[labels["sensor"]] = sensor.get("value")
            snapshot[node_id] = vdisks
        return snapshot

    def _assert_no_leader_gauges(self):
        # SQL can succeed on other nodes before the restarted node starts listening.
        deadline = time.monotonic() + self.MONITORING_TIMEOUT
        for node_id, node in self.cluster.nodes.items():
            sensors = self._read_leader_sensors(node, deadline)
            assert not sensors, f"Election-disabled node {node_id} exports leader gauges: {sensors}"

    def _group_gauges(self, snapshot):
        groups = defaultdict(dict)
        for node_id, vdisks in snapshot.items():
            for (group_id, order_number), gauges in vdisks.items():
                assert order_number not in groups[group_id], (
                    f"Duplicate VDisk {group_id}:{order_number} on node {node_id}"
                )
                groups[group_id][order_number] = dict(gauges, node_id=node_id)
        return groups

    def _validate_snapshot(self, snapshot, require_current_leader):
        groups = self._group_gauges(snapshot)
        if require_current_leader and set(groups) != set(self.group_sizes):
            return f"Missing current VDisk gauges: expected groups {set(self.group_sizes)}, got {set(groups)}"

        for group_id, members in groups.items():
            group_size = self.group_sizes[group_id]
            if require_current_leader and len(members) != group_size:
                return f"Group {group_id} has {len(members)} current VDisks instead of {group_size}"
            for order_number, gauges in members.items():
                missing = self.LEADER_SENSORS - gauges.keys()
                if missing or any(gauges.get(name) is None for name in self.LEADER_SENSORS):
                    return f"Incomplete gauges for {group_id}:{order_number}: {gauges}"

            leaders = [gauges for gauges in members.values() if gauges["IsLeader"]]
            if len(leaders) > 1:
                return f"Group {group_id} has multiple leaders: {leaders}"
            if require_current_leader and len(leaders) != 1:
                return f"Group {group_id} has no leader: {members}"
            if not leaders:
                continue

            leader = leaders[0]
            connected = leader["ConnectedPeers"] + 1
            if not leader["HasQuorum"] or not leader["Term"]:
                return f"Group {group_id} has a leader without quorum or term: {leader}"
            if 2 * connected <= group_size:
                return f"Group {group_id} leader lacks a strict majority: {leader}, size={group_size}"
            if connected > len(members):
                return f"Group {group_id} leader has incapable connected peers: {leader}, current={len(members)}"
            if require_current_leader:
                for order_number, gauges in members.items():
                    if not gauges["HasQuorum"] or gauges["Term"] != leader["Term"]:
                        return f"Group {group_id} VDisk {order_number} has a stale leader view: {gauges}"
                    if gauges["ConnectedPeers"] != group_size - 1:
                        return f"Group {group_id} VDisk {order_number} is not fully connected: {gauges}"
        return None

    def _check_leader_gauges(self, require_current_leader, required_node_id):
        timeout = self.CURRENT_LEADER_TIMEOUT if require_current_leader else self.MIXED_SETTLING_TIMEOUT
        deadline = time.monotonic() + timeout
        last_error = None
        last_snapshot = None
        while True:
            try:
                last_snapshot = self._read_leader_snapshot()
                last_error = self._validate_snapshot(last_snapshot, require_current_leader)
                if last_error is None and not last_snapshot.get(required_node_id):
                    last_error = f"Node {required_node_id} has no VDisk leader gauges"
                if last_error is None:
                    return
            except Exception as error:
                last_error = repr(error)
            if time.monotonic() >= deadline:
                break
            time.sleep(1)
        assert last_error is None, (
            f"VDisk leader gauges did not settle within {timeout}s: {last_error}; snapshot={last_snapshot}"
        )

    def test_rolling_upgrade_and_downgrade_with_election_disabled(self):
        self.setup_data()
        nodes = [*self.cluster.nodes.values(), *self.cluster.slots.values()]
        completed_steps = 0
        saw_all_current = False
        for _ in self.roll():
            self._exercise_io()
            self._assert_no_leader_gauges()
            saw_all_current |= all(node.binary_path == CURRENT_BINARY_PATH for node in nodes)
            completed_steps += 1

        assert completed_steps == 1 + 2 * len(nodes)
        assert saw_all_current
        assert all(node.binary_path != CURRENT_BINARY_PATH for node in nodes)

    def test_activation_on_fully_upgraded_cluster(self):
        self.setup_data()
        nodes = list(self.cluster.nodes.values())
        for node in nodes:
            logger.info("Upgrading node %s with election disabled", node.node_id)
            self._change_node_version(node, CURRENT_BINARY_PATH, "logfile_upgraded_")
            self._exercise_io()
            self._assert_no_leader_gauges()

        assert all(node.binary_path == CURRENT_BINARY_PATH for node in nodes)
        base_config = self.cluster.client.query_base_config().BaseConfig
        self.group_sizes = {int(group.GroupId): len(group.VSlotId) for group in base_config.Group}
        for index, node in enumerate(nodes):
            logger.info("Activating election on node %s", node.node_id)
            self._change_node_version(node, CURRENT_BINARY_PATH, "logfile_activated_", enable_election=True)
            self._exercise_io()
            self._check_leader_gauges(
                require_current_leader=index + 1 == len(nodes),
                required_node_id=node.node_id,
            )
