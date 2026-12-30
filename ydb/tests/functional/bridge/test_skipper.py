"""Automatic Skipper failover against real YDB bridge clusters."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from statistics import median
import subprocess
from threading import Event, Lock
import time
import urllib.error
import urllib.request
import uuid

import grpc
import pytest
import yatest.common
import ydb
from library.python.port_manager import PortManager

from common import BridgeKiKiMRTest
from ydb.public.api.grpc.draft import ydb_bridge_v1_pb2_grpc as bridge_grpc
from ydb.public.api.grpc.draft import ydb_tablet_v1_pb2_grpc as tablet_grpc
from ydb.public.api.protos.draft import ydb_bridge_pb2 as bridge
from ydb.public.api.protos.draft import ydb_tablet_pb2 as tablet
from ydb.public.api.protos.ydb_bridge_common_pb2 import PileState
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.common.msgbus_types import MessageBusStatus
from ydb.tests.library.common.types import Erasure, TabletTypes
from ydb.tests.library.harness import daemon


TOKEN = (("x-ydb-auth-ticket", "root@builtin"),)
PRIMARY = PileState.PRIMARY
SYNC = PileState.SYNCHRONIZED
DISCONNECTED = PileState.DISCONNECTED
UNSYNC = PileState.NOT_SYNCHRONIZED


def http(url, body=None, timeout=3):
    request = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                     headers={} if body is None else {"Content-Type": "application/json"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        response = opener.open(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response)


def eventually(action, description, timeout=120):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = action()
            if result:
                return result
        except (AssertionError, grpc.RpcError, OSError, ValueError) as error:
            last = error
        time.sleep(0.25)
    raise AssertionError("Timed out waiting for %s; last=%r" % (description, last))


def state_rpc(node, connectivity=True):
    request = bridge.GetClusterStateRequest(include_pile_connectivity=connectivity)
    request.operation_params.operation_timeout.seconds = 5
    with grpc.insecure_channel(node.endpoint) as channel:
        response = bridge_grpc.BridgeServiceStub(channel).GetClusterState(
            request, metadata=TOKEN, timeout=7)
    assert response.operation.status == StatusIds.SUCCESS, response
    result = bridge.GetClusterStateResult()
    assert response.operation.result.Unpack(result), response
    return result


class Skipper:
    def __init__(self, binary, directory, piles, port, *, timing=None, health_endpoints_per_pile=2):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.url = "http://127.0.0.1:%d" % port
        token = self.directory / "token"
        token.write_text("root@builtin\n")
        token.chmod(0o600)
        config = dict(cluster_id="functional-test", endpoints={
            name: ["grpc://" + node.endpoint for node in nodes] for name, nodes in piles.items()},
            auth=dict(token_file=str(token)), http=dict(listen="127.0.0.1:%d" % port),
            timing=timing or {}, health_endpoints_per_pile=health_endpoints_per_pile)
        config_path = self.directory / "config.json"
        config_path.write_text(json.dumps(config, indent=2))
        self.log = (self.directory / "skipper.log").open("w")
        self.process = subprocess.Popen([binary, "--config", str(config_path), "--state-dir", str(self.directory)],
                                        stdin=subprocess.DEVNULL, stdout=self.log, stderr=subprocess.STDOUT)
        try:
            self.state()
        except BaseException:
            self.close()
            raise

    def state(self):
        assert self.process.poll() is None, "Skipper exited; see %s" % self.directory

        def read():
            status, result = http(self.url + "/api/state")
            return result if status == 200 and result["controller_ready"] else None
        return eventually(read, "Skipper readiness", timeout=20)

    def mode(self, mode):
        for _ in range(20):
            state = self.state()
            body = dict(mode=mode, expected_boot_id=state["controller_boot_id"],
                        expected_mode_revision=state["mode_revision"], request_id=uuid.uuid4().hex)
            if mode == "auto":
                body["reviewed_snapshot_revision"] = state["snapshot_revision"]
            status, result = http(self.url + "/api/mode", body, timeout=18)
            if status == 409 and result.get("error") == "SNAPSHOT_CHANGED":
                # A definite refusal consumes this revision. Never repeat an uncertain POST.
                time.sleep(0.25)
                continue
            assert status == 200, (status, result)
            return
        raise AssertionError("Could not review a stable Auto snapshot")

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
                raise
        self.log.close()


class LoadedWrites:
    """Continuous bounded writes; audit exactly the rows acknowledged by YDB."""

    def __init__(self, test, pile, workers=4):
        self.test = test
        self.pile = pile
        self.workers = workers
        self.stop = Event()
        self.lock = Lock()
        self.acknowledgements = {}
        self.successful = []
        self.counts = [0] * workers
        self.last_success = [None] * workers
        self.last_errors = [None] * workers
        self.failures = Counter()
        self.futures = []
        self.executor = None
        self.driver = None

    @staticmethod
    def settings():
        return (ydb.BaseRequestSettings().with_operation_timeout(1.5)
                .with_cancel_after(1.5).with_timeout(2))

    def create(self):
        self.test.query(self.pile, "CREATE TABLE `/Root/rto_load` "
                        "(id Uint64, value Utf8, PRIMARY KEY(id));", scheme=True)

    def __enter__(self):
        self.create()
        self.driver = ydb.Driver(ydb.DriverConfig(
            endpoint="grpc://" + self.test.pile_nodes[self.pile][0].endpoint,
            database="/Root", disable_discovery=True))
        self.test.cleanup.callback(self.close)
        try:
            self.driver.wait(timeout=15)
            self.executor = ThreadPoolExecutor(max_workers=self.workers)
            self.futures = [self.executor.submit(self.write, worker) for worker in range(self.workers)]
            eventually(self.ready, "writes from every load worker", timeout=15)
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self):
        self.stop.set()
        try:
            if self.executor is not None:
                self.executor.shutdown(wait=True)
                self.executor = None
                for future in self.futures:
                    future.result()
        finally:
            if self.driver is not None:
                driver, self.driver = self.driver, None
                self.test.stop_driver(driver)

    def write(self, worker):
        session = query = None
        serial = 0
        statement = ("DECLARE $id AS Uint64; DECLARE $value AS Utf8; "
                     "UPSERT INTO `/Root/rto_load` (id,value) VALUES ($id,$value);")
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                if session is None:
                    session = self.driver.table_client.session().create(settings=self.settings())
                if query is None:
                    query = session.prepare(statement, settings=self.settings())
                serial += 1
                key = (worker + 1) * 1_000_000_000 + serial
                value = "writer-%d-row-%d-%s" % (worker, serial, "x" * 256)
                sent = time.monotonic()
                session.transaction(ydb.SerializableReadWrite()).execute(
                    query, {"$id": key, "$value": value}, commit_tx=True, settings=self.settings())
                self.acknowledge(worker, key, value, sent)
            except (ydb.Error, grpc.RpcError) as error:
                self.fail(worker, error)
                if isinstance(error, (ydb.BadSession, ydb.SessionExpired, ydb.SessionBusy)):
                    session = query = None
            self.stop.wait(max(0, 0.05 - (time.monotonic() - started)))

    def acknowledge(self, worker, key, value, sent):
        finished = time.monotonic()
        with self.lock:
            self.acknowledgements[key] = value
            self.successful.append((sent, finished, worker))
            self.counts[worker] += 1
            self.last_success[worker] = finished

    def fail(self, worker, error):
        with self.lock:
            self.last_errors[worker] = str(error)[:500]
            self.failures[type(error).__name__] += 1

    def ready(self, require_fresh=False):
        for future in self.futures:
            if future.done():
                future.result()
                raise AssertionError("Load writer stopped unexpectedly")
        with self.lock:
            now = time.monotonic()
            return (all(count >= 4 for count in self.counts)
                    and (not require_fresh or all(at is not None and now - at <= 2
                                                  for at in self.last_success)))

    def first_ack_after(self, boundary):
        self.ready()
        with self.lock:
            return min((record for record in self.successful if record[0] >= boundary),
                       key=lambda record: record[1], default=None)

    def recovery_elapsed(self, committed, started):
        # A write sent after observing the commit proves fresh service recovery.
        # Wait longer than the SLA so an RTO failure can still audit every ACK.
        first = eventually(lambda: self.first_ack_after(committed), "acknowledged post-failover write",
                           timeout=max(0, 60 - (time.monotonic() - started)))
        elapsed = first[1] - started
        self.test.logger.info("Skipper restored loaded writes after %.3f seconds", elapsed)
        return elapsed

    def longest_pauses(self, started):
        """The longest time without an acknowledgement since started, for every worker."""
        with self.lock:
            records = list(self.successful)
        pauses = []
        for worker in range(self.workers):
            acks = [finished for _, finished, owner in records if owner == worker and finished >= started]
            pauses.append(max((after - before for before, after in zip([started] + acks, acks)), default=None))
        return pauses

    def verify(self, pile):
        assert self.stop.is_set(), "Stop writers before taking the complete ACK audit"
        for future in self.futures:
            future.result()
        assert all(self.counts), self.counts
        keys = sorted(self.acknowledgements)
        for offset in range(0, len(keys), 500):
            expected = {key: self.acknowledgements[key] for key in keys[offset:offset + 500]}
            result = self.test.query(pile, "SELECT id,value FROM `/Root/rto_load` WHERE id IN (%s)" %
                                     ",".join("%dul" % key for key in expected))
            assert {row.id: row.value for row in result[0].rows} == expected


class LoadedShards(LoadedWrites):
    """Every worker writes to a shard of its own."""

    def create(self):
        borders = ",".join("%dul" % ((worker + 1) * 1_000_000_000) for worker in range(1, self.workers))
        self.test.query(self.pile, "CREATE TABLE `/Root/rto_load` (id Uint64, value Utf8, PRIMARY KEY(id)) "
                        "WITH (PARTITION_AT_KEYS = (%s), AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = %d);" %
                        (borders, self.workers), scheme=True)


class LoadedTopic(LoadedWrites):
    """Every worker writes to a topic partition of its own; audit exactly the acknowledged messages."""

    def create(self):
        self.test.query(self.pile, "CREATE TOPIC `/Root/rto_topic` (CONSUMER audit) "
                        "WITH (min_active_partitions = %d);" % self.workers, scheme=True)

    def write(self, worker):
        writer = None
        serial = 0
        try:
            while not self.stop.is_set():
                sent = time.monotonic()
                try:
                    if writer is None:
                        writer = self.driver.topic_client.writer("/Root/rto_topic", partition_id=worker)
                    serial += 1
                    value = "writer-%d-message-%d-%s" % (worker, serial, "x" * 256)
                    # The SDK reconnects and resends by itself, so the wait covers the whole outage.
                    ack = writer.async_write_with_ack(value)
                    while not ack.done():
                        if self.stop.is_set():
                            return
                        wait([ack], timeout=0.25)
                    ack.result()
                    self.acknowledge(worker, (worker, serial), value, sent)
                except ydb.Error as error:
                    self.fail(worker, error)
                    if writer is not None:
                        broken, writer = writer, None
                        broken.close(flush=False, timeout=10)
                self.stop.wait(max(0, 0.05 - (time.monotonic() - sent)))
        finally:
            if writer is not None:
                writer.close(flush=False, timeout=10)

    def verify(self, pile):
        assert self.stop.is_set(), "Stop writers before taking the complete ACK audit"
        for future in self.futures:
            future.result()
        assert all(self.counts), self.counts
        missing = set(self.acknowledgements.values())
        driver = ydb.Driver(ydb.DriverConfig(
            endpoint="grpc://" + self.test.pile_nodes[pile][0].endpoint, database="/Root", disable_discovery=True))
        try:
            driver.wait(timeout=15)
            # Nothing is committed, so that every audit reads the topic from the beginning.
            with driver.topic_client.reader("/Root/rto_topic", consumer="audit") as reader:
                deadline = time.monotonic() + 60
                while missing:
                    try:
                        batch = reader.receive_batch(timeout=max(0.1, deadline - time.monotonic()))
                    except TimeoutError:
                        break
                    missing.difference_update(message.data.decode() for message in batch.messages)
        finally:
            self.test.stop_driver(driver)
        assert not missing, (len(missing), sorted(missing)[:10])


class RealSkipperCluster(BridgeKiKiMRTest):
    def setup_method(self, method):
        self.hold_stage2 = method.__name__ == "test_stage2_failure"
        self.skipper = None
        self.ports = PortManager()
        self.cleanup = ExitStack()
        self.cleanup.callback(self.ports.release)
        self.bridge_clients = {}
        self.cleanup.callback(self.close_cluster)
        self.rows = {i: "acknowledged-%d-%s" % (i, "x" * 4096) for i in range(64)}
        self.output = Path(yatest.common.test_output_path("skipper"))
        self.output.mkdir(parents=True, exist_ok=True)
        try:
            super().setup_method()
            # The harness can attempt binding before SchemeShard is ready and
            # ignore its error. Check the stored binding and repair it if needed.
            pools = {pool["name"]: pool["kind"] for pool in self.configurator.dynamic_storage_pools}
            token = self.cluster.root_token or self.configurator.default_clusteradmin

            def storage_bound():
                response = self.cluster.client.describe("/" + self.cluster.domain_name, token or "")
                assert response.Status == MessageBusStatus.MSTATUS_OK, response
                actual = {pool.Name: pool.Kind for pool in response.PathDescription.DomainDescription.StoragePools}
                if actual == pools:
                    return True
                self.cluster.client.bind_storage_pools(self.cluster.domain_name, pools, token=token)
                return False

            eventually(storage_bound, "storage pool binding before table creation")
        except BaseException:
            self.cleanup.close()
            raise

    def configure_cluster(self):
        # Skipper intentionally sends whole-cluster SelfCheck with no database.
        # The general bridge harness disables this by default.
        self.configurator.yaml_config.setdefault("feature_flags", {})["allow_ydb_requests_without_database"] = True
        if self.hold_stage2:
            # Only this scenario changes sync rate: its later Rejoin must remain
            # in stage 2 long enough to inject loss after proving participation.
            self.configurator.yaml_config.setdefault("blob_storage_config", {})["bridge_sync_rate_bytes_per_second"] = 1024

    def teardown_method(self):
        self.cleanup.close()

    def close_cluster(self):
        if hasattr(self, "cluster"):
            super().teardown_method()

    def query(self, pile, query, scheme=False, timeout=120):
        def attempt():
            node = self.pile_nodes[pile][0]
            driver = ydb.Driver(ydb.DriverConfig(
                endpoint="grpc://" + node.endpoint, database="/Root", disable_discovery=True))
            pool = ydb.SessionPool(driver, size=1)
            try:
                def operation(session):
                    settings = ydb.BaseRequestSettings().with_timeout(10)
                    if scheme:
                        session.execute_scheme(query, settings=settings)
                        return True
                    return session.transaction(ydb.SerializableReadWrite()).execute(
                        query, commit_tx=True, settings=settings)
                try:
                    return pool.retry_operation_sync(operation, retry_settings=ydb.RetrySettings(
                        max_retries=0, get_session_client_timeout=5)) or True
                except (grpc.RpcError, ydb.Error, ydb.SessionPoolEmpty) as error:
                    raise AssertionError(str(error)) from error
            finally:
                pool.stop(timeout=5)
                self.stop_driver(driver)
        return eventually(attempt, "table operation through %s" % pile, timeout)

    def create_data(self):
        self.query("r1", "CREATE TABLE `/Root/p0_data` (id Uint64, value Utf8, PRIMARY KEY(id));", scheme=True)
        values = ",".join('(%du,"%s")' % (key, value) for key, value in self.rows.items())
        self.query("r1", "UPSERT INTO `/Root/p0_data` (id,value) VALUES " + values)
        self.check_data("r1")

    def check_data(self, pile):
        result = self.query(pile, "SELECT id,value FROM `/Root/p0_data` ORDER BY id")
        assert {row.id: row.value for row in result[0].rows} == self.rows

    def write_after_fault(self, pile):
        self.query(pile, 'UPSERT INTO `/Root/p0_data` (id,value) VALUES (999u,"after-failover")')
        self.rows[999] = "after-failover"
        self.check_data(pile)

    def start_skipper(self, piles=None, *, timing=None, health_endpoints_per_pile=2):
        binary = yatest.common.binary_path("ydb/apps/bridge_skipper/bridge_skipper")
        endpoints = self.pile_nodes if piles is None else {name: self.pile_nodes[name] for name in piles}
        self.skipper = Skipper(binary, self.output / "controller", endpoints, self.ports.get_port(),
                               timing=timing, health_endpoints_per_pile=health_endpoints_per_pile)
        self.cleanup.callback(self.skipper.close)
        self.wait_snapshot(lambda s: len(s["cards"]) == len(self.pile_names)
                           and all(card["verdict"] == "HEALTHY" for card in s["cards"]),
                           "BSC warm-up", timeout=150)
        return self.skipper.state()

    def wait_snapshot(self, predicate, description, timeout=150):
        def check():
            state = self.skipper.state()
            return state if predicate(state) else None
        return eventually(check, description, timeout)

    def guarded_update(self, changes, via="r1"):
        node = self.pile_nodes[via][0]
        before = eventually(lambda: state_rpc(node, connectivity=False), "preparation generation", timeout=60)
        request = bridge.UpdateClusterStateRequest(expected_generation=before.generation)
        request.operation_params.operation_timeout.seconds = 25
        request.updates.extend(PileState(pile_name=name, state=state) for name, state in changes.items())
        completed = {PileState.SUSPENDED: DISCONNECTED, UNSYNC: SYNC}
        last_sent = None

        def observed():
            nonlocal last_sent
            current = state_rpc(node, connectivity=False)
            actual = {p.pile_name: p.state for p in current.pile_states}
            if current.generation > before.generation:
                assert all(actual.get(name) in (state, completed.get(state, state))
                           for name, state in changes.items()), current
                return current
            if current.generation != before.generation:
                return None
            if last_sent is not None and time.monotonic() - last_sent < 5:
                return None
            # Every retry retains the original guard. If an acknowledgement
            # was lost, a resend cannot restart Rejoin in a newer generation.
            try:
                with grpc.insecure_channel(node.endpoint) as channel:
                    response = bridge_grpc.BridgeServiceStub(channel).UpdateClusterState(
                        request, metadata=TOKEN, timeout=27)
                if response.operation.status in (StatusIds.BAD_REQUEST, StatusIds.UNAUTHORIZED):
                    raise RuntimeError(str(response))
                self.logger.debug("Preparation request: %s; response: %s", request, response)
            except grpc.RpcError as error:
                self.logger.debug("Preparation request: %s; error: %s", request, error)
            last_sent = time.monotonic()
            return None

        current = eventually(observed, "observed guarded preparation state", timeout=120)
        self.logger.debug("Observed preparation state: %s", current)
        return before.generation

    def kill_pile(self, pile):
        nodes = self.pile_nodes[pile]
        with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
            list(executor.map(daemon.Daemon.kill, nodes))
        assert all(not node.is_alive() for node in nodes)

    def check_processes(self, pids):
        assert all(node.is_alive() and node.pid == pids[node_id]
                   for node_id, node in self.cluster.nodes.items()), pids

    def restart_bsc(self, pile):
        # One bounded call: an uncertain poison must not be retried.
        with grpc.insecure_channel(self.pile_nodes[pile][0].endpoint) as channel:
            response = tablet_grpc.TabletServiceStub(channel).RestartTablet(
                tablet.RestartTabletRequest(tablet_id=TabletTypes.FLAT_BS_CONTROLLER.tablet_id_for(0)),
                metadata=TOKEN, timeout=5)
        assert response.status in (StatusIds.SUCCESS, StatusIds.UNAVAILABLE), response

    def assert_auto_commit(self, failed, expected, generation):
        state = self.skipper.state()
        if state["decision"]["kind"] == "READY":
            plan = state["decision"]["plan"]
            assert int(plan["expected_generation"]) == generation, state
            assert plan["update"] == expected, state
        self.skipper.mode("auto")
        expected_states = {name: "DISCONNECTED" if name == failed else
                           "PRIMARY" if expected.get(name) == "PRIMARY" or name == "r1" else "SYNCHRONIZED"
                           for name in self.pile_names}
        state = self.wait_snapshot(lambda s: s["view"] and {
            p["name"]: p["state"] for p in s["view"]["piles"]} == expected_states, "committed failover")
        assert int(state["view"]["generation"]) > generation, state
        attempt = state["last_mutation"]
        assert int(attempt["expected_generation"]) == generation, attempt
        assert attempt["update"] == expected, attempt
        survivor = next(name for name, value in expected_states.items() if value == "PRIMARY")
        self.check_data(survivor)
        self.write_after_fault(survivor)


class SkipperScenarios(RealSkipperCluster):
    def test_primary_failure(self):
        self.create_data()
        before = self.start_skipper()
        generation = int(before["view"]["generation"])
        self.kill_pile("r1")
        self.assert_auto_commit("r1", {"r1": "DISCONNECTED", "r2": "PRIMARY"}, generation)

    def test_stage2_failure(self):
        self.create_data()
        self.start_skipper()
        self.guarded_update({"r2": DISCONNECTED})
        eventually(lambda: next(p.state for p in state_rpc(self.pile_nodes["r1"][0]).pile_states
                                if p.pile_name == "r2") == DISCONNECTED, "preparation disconnect")
        new_rows = {key: "y" * 4096 for key in range(1000, 1064)}
        values = ",".join('(%du,"%s")' % (key, value) for key, value in new_rows.items())
        self.query("r1", "UPSERT INTO `/Root/p0_data` (id,value) VALUES " + values)
        self.rows.update(new_rows)
        self.guarded_update({"r2": UNSYNC})

        def stage2():
            result = state_rpc(self.pile_nodes["r1"][0])
            states = {p.pile_name: p.state for p in result.pile_states}
            return result if (states.get("r2") == UNSYNC
                              and result.pile_connectivity.generation == result.generation and any(
                p.pile_name == "r2" and p.in_config_quorum and p.in_data_quorum
                for p in result.pile_connectivity.piles)) else None
        before = eventually(stage2, "real NOT_SYNCHRONIZED stage-2 participation", timeout=180)
        self.wait_snapshot(lambda s: s["view"] and int(s["view"]["generation"]) == before.generation,
                           "Skipper observes stage 2")
        self.kill_pile("r2")
        self.assert_auto_commit("r2", {"r2": "DISCONNECTED"}, before.generation)


class TestSkipperTwoPiles(SkipperScenarios):
    pile_names = ("r1", "r2")
    nodes_count = 16


class TestSkipperThreePiles(SkipperScenarios):
    pile_names = ("r1", "r2", "r3")
    nodes_count = 24


class TestSkipperSuspended(RealSkipperCluster):
    pile_names = ("r1", "r2")
    nodes_count = 16

    def configure_cluster(self):
        super().configure_cluster()
        # Keep CMS on one known r2 node. Pausing it models an unavailable CMS
        # and holds the real SUSPENDED state before its automatic completion.
        self.configurator.yaml_config.setdefault("system_tablets", {})["cms"] = [{"node": [2]}]

    def test_lost_suspended_is_blocked(self):
        self.create_data()
        self.start_skipper()
        cms = self.cluster.nodes[2]
        assert cms in self.pile_nodes["r2"]
        cms.freeze()
        self.cleanup.callback(lambda: cms.unfreeze() if cms.is_alive() else None)
        self.guarded_update({"r2": PileState.SUSPENDED})
        before = self.wait_snapshot(lambda s: s["view"] and any(
            p["name"] == "r2" and p["state"] == "SUSPENDED" for p in s["view"]["piles"]),
            "real SUSPENDED state while CMS is paused")
        self.skipper.mode("auto")
        self.kill_pile("r2")
        blocked = self.wait_snapshot(lambda s: s["decision"]["blocker"] == "SUSPENDED_PILE_LOST",
                                     "lost SUSPENDED blocker")
        assert blocked["last_mutation"] is None, blocked
        assert blocked["view"]["generation"] == before["view"]["generation"], blocked
        assert not blocked["decision"]["plan"], blocked


class TestSkipperFailoverLatency(RealSkipperCluster):
    erasure = Erasure.NONE
    pile_names = ("r1", "r2")
    nodes_count = 6
    use_in_memory_pdisks = True

    @pytest.mark.parametrize("fault", ("kill_two", "kill_all", "freeze_all"))
    def test_default_failover_commits_within_20_seconds(self, fault):
        self.create_data()
        before = self.start_skipper()
        self.skipper.mode("auto")
        generation = int(before["view"]["generation"])
        affected = self.pile_nodes["r1"][:2] if fault == "kill_two" else self.pile_nodes["r1"]
        if fault == "freeze_all":
            for node in affected:
                self.cleanup.callback(lambda node=node: node.unfreeze() if node.is_alive() else None)
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=len(affected)) as executor:
            list(executor.map(lambda node: node.freeze() if fault == "freeze_all" else daemon.Daemon.kill(node), affected))
        expected = {"r1": "DISCONNECTED", "r2": "PRIMARY"}
        state = self.wait_snapshot(
            lambda s: s["view"] and {pile["name"]: pile["state"] for pile in s["view"]["piles"]} == expected,
            "default automatic failover within 20 seconds", timeout=max(0, 20 - (time.monotonic() - started)))
        elapsed = time.monotonic() - started
        assert elapsed <= 20, (elapsed, state)
        self.logger.info("Skipper committed failover after %.3f seconds (%s)", elapsed, fault)
        attempt = state["last_mutation"]
        assert int(attempt["expected_generation"]) == generation, attempt
        assert attempt["update"] == expected, attempt
        self.check_data("r2")
        self.write_after_fault("r2")
        # A completed failover must not produce another update on later polls.
        time.sleep(3)
        records = [json.loads(line) for line in (self.skipper.directory / "skipper.log").read_text().splitlines()]
        sends = [record for record in records if record.get("event") == "mutation_sent"]
        assert len(sends) == 1, sends
        assert int(sends[0]["expected_generation"]) == generation, sends

    def test_default_failover_restores_loaded_writes_within_20_seconds(self):
        self.create_data()
        elapsed = recovery_error = None
        with LoadedWrites(self, "r2") as load:
            # Load stays active through the healthy warm-up and the fault.
            before = self.start_skipper()
            self.skipper.mode("auto")
            generation = int(before["view"]["generation"])
            primary = self.pile_nodes["r1"]
            for node in primary:
                self.cleanup.callback(lambda node=node: node.unfreeze() if node.is_alive() else None)
            eventually(lambda: load.ready(require_fresh=True), "fresh writes from every worker before the fault", timeout=5)
            started = time.monotonic()
            with ThreadPoolExecutor(max_workers=len(primary)) as freezer:
                list(freezer.map(lambda node: node.freeze(), primary))
            expected = {"r1": "DISCONNECTED", "r2": "PRIMARY"}
            state = self.wait_snapshot(
                lambda state: state["view"] and {
                    pile["name"]: pile["state"] for pile in state["view"]["piles"]} == expected,
                "committed failover under write load", timeout=60)
            committed = time.monotonic()
            attempt = state["last_mutation"]
            assert int(state["view"]["generation"]) > generation, state
            assert int(attempt["expected_generation"]) == generation, attempt
            assert attempt["update"] == expected, attempt
            try:
                elapsed = load.recovery_elapsed(committed, started)
            except AssertionError as error:
                recovery_error = error
            # Keep observing after recovery to catch a repeated mutation.
            time.sleep(3)

        load.verify("r2")
        self.check_data("r2")
        self.write_after_fault("r2")
        records = [json.loads(line) for line in (self.skipper.directory / "skipper.log").read_text().splitlines()]
        sends = [record for record in records if record.get("event") == "mutation_sent"]
        assert len(sends) == 1, sends
        assert int(sends[0]["expected_generation"]) == generation, sends
        assert recovery_error is None, recovery_error
        assert elapsed <= 20, (elapsed, load.last_errors, state)


class TestSkipperSecondaryLoss(RealSkipperCluster):
    erasure = Erasure.NONE
    pile_names = ("r1", "r2", "r3")
    nodes_count = 9
    use_in_memory_pdisks = True

    @pytest.mark.parametrize("secondary,restart_bsc", (("r2", False), ("r3", False), ("r3", True)),
                             ids=("r2", "r3", "fallback"))
    def test_secondary_freeze_restores_loaded_writes_within_20_seconds(self, secondary, restart_bsc):
        self.create_data()
        pids = {node_id: node.pid for node_id, node in self.cluster.nodes.items()}
        elapsed = recovery_error = None
        expected = {"r1": "PRIMARY", "r2": "SYNCHRONIZED", "r3": "SYNCHRONIZED"}
        expected[secondary] = "DISCONNECTED"
        with LoadedWrites(self, "r1") as load:
            before = self.start_skipper()
            if not restart_bsc:
                self.skipper.mode("auto")
            generation = int(before["view"]["generation"])
            for node in self.pile_nodes[secondary]:
                self.cleanup.callback(lambda node=node: node.unfreeze() if node.is_alive() else None)
            eventually(lambda: load.ready(require_fresh=True), "fresh writes before secondary loss", timeout=5)
            started = time.monotonic()
            with ThreadPoolExecutor(max_workers=len(self.pile_nodes[secondary])) as freezer:
                list(freezer.map(lambda node: node.freeze(), self.pile_nodes[secondary]))

            if restart_bsc:
                # Force real fallback instead of relying on BSC failure timing.
                self.restart_bsc("r1")

                def fallback_failed(snapshot):
                    target = next((pile for pile in snapshot["piles"] if pile["name"] == secondary), {})
                    return target.get("verdict") == "FAILED" and any(
                        "outside fallback" in reason for reason in target.get("reasons", []))

                self.wait_snapshot(fallback_failed, "decisive secondary fallback proof",
                                   timeout=max(0, 20 - (time.monotonic() - started)))
                self.skipper.mode("auto")

            def disconnected(state):
                if not state["view"]:
                    return False
                states = {pile["name"]: pile["state"] for pile in state["view"]["piles"]}
                if states.get("r1") != "PRIMARY":
                    raise RuntimeError("Secondary loss changed the primary: %r" % state)
                return states == expected

            state = self.wait_snapshot(disconnected, "only the frozen secondary disconnected", timeout=60)
            committed = time.monotonic()
            assert int(state["view"]["generation"]) > generation, state
            assert state["controller_boot_id"] == before["controller_boot_id"], state
            attempt = state["last_mutation"]
            assert int(attempt["expected_generation"]) == generation, attempt
            assert attempt["update"] == {secondary: "DISCONNECTED"}, attempt
            try:
                elapsed = load.recovery_elapsed(committed, started)
            except AssertionError as error:
                recovery_error = error
            time.sleep(3)

        # Check the complete ACK set while the lost pile remains frozen.
        survivors = [name for name in self.pile_names if name != secondary]
        for pile in survivors:
            load.verify(pile)
            self.check_data(pile)
        self.write_after_fault("r1")
        self.check_processes(pids)
        records = [json.loads(line) for line in (self.skipper.directory / "skipper.log").read_text().splitlines()]
        sends = [record for record in records if record.get("event") == "mutation_sent"]
        assert len(sends) == 1 and int(sends[0]["expected_generation"]) == generation, sends

        # External lifecycle administration requires Observe (operations runbook).
        self.skipper.mode("observe")
        # Resume the same processes, explicitly rejoin, and audit the recovered copy.
        for node in self.pile_nodes[secondary]:
            node.unfreeze()
        self.guarded_update({secondary: UNSYNC})

        def synchronized():
            report = state_rpc(self.pile_nodes["r1"][0], connectivity=False)
            states = {pile.pile_name: pile.state for pile in report.pile_states}
            assert states.get("r1") == PRIMARY, report
            return states == {"r1": PRIMARY, "r2": SYNC, "r3": SYNC}

        eventually(synchronized, "resumed secondary synchronized", timeout=180)
        load.verify(secondary)
        self.check_data(secondary)
        assert recovery_error is None, recovery_error
        assert elapsed <= 20, (elapsed, load.last_errors, state)


class TestSkipperSecondaryLossTablets(RealSkipperCluster):
    """What the loss of a secondary pile costs the tablets which run on the surviving piles."""

    pile_names = ("r1", "r2", "r3")
    nodes_count = 24
    use_in_memory_pdisks = True
    failover_wait_ms = 0

    # The requests answered by the bridge proxy only when every pile in data quorum has answered.
    FULL_QUORUM_REQUESTS = ("Put", "Patch", "Block", "GetBlock", "CollectGarbage", "Status")

    def configure_cluster(self):
        super().configure_cluster()
        # Topics need a pool of exactly the kind the default channel profile has, and it follows default_disk_type.
        kind = self.configurator.yaml_config["default_disk_type"].lower()
        self.configurator.dynamic_storage_pools = [dict(pool, kind=kind) for pool in self.configurator.dynamic_storage_pools]
        self.configurator.yaml_config.setdefault("immediate_controls_config", {})["dsproxy_controls"] = {
            "bridge_failover_wait_ms": self.failover_wait_ms}

    @staticmethod
    def whiteboard(nodes, handler, field):
        """What every node reports about itself, with the node."""
        def read(node):
            status, result = http("http://%s:%d/viewer/json/%s?enums=true&node_id=." % (node.host, node.mon_port, handler),
                                  timeout=10)
            assert status == 200, (node.node_id, status)
            return [(node, item) for item in result.get(field, [])]

        with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
            return [item for items in executor.map(read, nodes) for item in items]

    def leaders(self, nodes):
        """Active leader tablets of the nodes, by tablet id."""
        found = {}
        for node, item in self.whiteboard(nodes, "tabletinfo", "TabletStateInfo"):
            if item.get("State") != "Active" or int(item.get("FollowerId", 0)):
                continue
            tablet_id = int(item["TabletId"])
            leader = dict(type=item["Type"], node=node.node_id, generation=int(item["Generation"]))
            if tablet_id not in found or found[tablet_id]["generation"] < leader["generation"]:
                found[tablet_id] = leader
        return found

    @staticmethod
    def wait_counters(nodes):
        """Counters of the errors held by the bridge proxies, for every node."""
        def read(node):
            status, result = http("http://%s:%d/counters/counters=dsproxynode/json" % (node.host, node.mon_port), timeout=10)
            assert status == 200, (node.node_id, status)
            return {item["labels"]["sensor"]: item["value"] for item in result["sensors"]
                    if item["labels"].get("subsystem") == "bridge_failover_wait"}

        with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
            return list(executor.map(read, nodes))

    def wait_totals(self, nodes):
        """How many errors have been held on all the nodes since they started, and what has become of them."""
        counters = self.wait_counters(nodes)
        return {name: sum(node.get(name, 0) for node in counters)
                for name in ("ErrorsHeld", "RequestsRestarted", "ErrorsExpired", "ErrorsOverBudget")}

    def watch_held(self, nodes, stop):
        """The most requests and bytes seen held by a node at once."""
        peak = dict(RequestsHeld=0, BytesHeld=0)
        while not stop.wait(0.5):
            for counters in self.wait_counters(nodes):
                for name in peak:
                    peak[name] = max(peak[name], counters.get(name, 0))
        return peak

    def read_log(self, node, since, generation, lost_groups):
        """
        Errors of the lost pile, held errors by whether they are of the lost pile, deaths of the tablets and the time when
        the node has applied the cluster state, if it has.
        """
        errors, held, deaths, applied = [], Counter(), [], None
        with open(node.ydbd_log_file_path, errors="replace") as log:
            for line in log:
                if not any(mark in line for mark in ("marker=BPB02", "marker=BPB14", "marker=TSYS31",
                                                     "Local bridge cluster state applied")):
                    continue
                at = datetime.fromisoformat(line.split(" ", 1)[0])
                if at < since:
                    continue
                if "marker=BPB02" in line or "marker=BPB14" in line:
                    request = re.search(r"TEv(\w+)Result ", line).group(1)
                    group_id = int(re.search(r"\bgroupId=(\d+)", line).group(1))
                    is_held = "marker=BPB14" in line
                    if is_held:
                        held["lost_pile" if group_id in lost_groups else "other_piles"] += 1
                    if ((is_held or re.search(r"\bstatus=ERROR\b", line)) and request in self.FULL_QUORUM_REQUESTS
                            and group_id in lost_groups):
                        errors.append((at, group_id, request, is_held))
                elif "marker=TSYS31" in line:
                    deaths.append((at, int(re.search(r"\btablet=(\d+)", line).group(1)),
                                   re.search(r"\bEReason=(\S+)", line).group(1)))
                elif int(re.search(r"\bgeneration=(\d+)", line).group(1)) == generation and applied is None:
                    applied = at
        return (errors, held, deaths, applied) if applied else None

    def report(self, fault, since, generation, lost_groups, survivors, before, after):
        reasons, requests, held, first_errors, intervals = {}, Counter(), Counter(), [], []
        for node in survivors:
            errors, node_held, deaths, applied = eventually(lambda: self.read_log(node, since, generation, lost_groups),
                                                            "cluster state %d on node %d" % (generation, node.node_id),
                                                            timeout=60)
            for at, tablet_id, reason in deaths:
                reasons.setdefault(tablet_id, []).append((at, reason))
            held.update(node_held)
            requests.update(request for _, _, request, is_held in errors if not is_held)
            # The wait has to last this long in the proxy of every group whose request has failed.
            first = {}
            for at, group_id, _, _ in errors:
                first[group_id] = min(at, first.get(group_id, at))
            first_errors.extend((at - since).total_seconds() for at in first.values())
            intervals.extend((applied - at).total_seconds() for at in first.values() if at <= applied)
        restarted = []
        for tablet_id, leader in sorted(before.items()):
            if after[tablet_id]["generation"] != leader["generation"]:
                deaths = [reason for _, reason in sorted(reasons.get(tablet_id, []))]
                restarted.append(dict(tablet=tablet_id, type=leader["type"], before=leader, after=after[tablet_id],
                                      first_reason=deaths[0] if deaths else "unknown", reasons=dict(Counter(deaths))))
        return dict(
            fault=fault,
            survivor_leaders=dict(Counter(leader["type"] for leader in before.values())),
            restarted=dict(Counter(leader["type"] for leader in restarted)),
            first_reasons=dict(Counter(leader["first_reason"] for leader in restarted)),
            pile_errors=dict(requests),
            held_errors=dict(held),
            proxies_with_errors=len(first_errors),
            first_error_seconds=min(first_errors, default=None),
            error_to_exclusion_seconds=dict(
                count=len(intervals), min=min(intervals), median=median(intervals), max=max(intervals)) if intervals else None,
            details=restarted)

    @pytest.mark.parametrize("fault", ("freeze", "kill"))
    def test_secondary_loss_keeps_acknowledged_writes(self, fault):
        self.create_data()
        lost = self.pile_nodes["r3"]
        survivors = self.pile_nodes["r1"] + self.pile_nodes["r2"]
        expected = {"r1": "PRIMARY", "r2": "SYNCHRONIZED", "r3": "DISCONNECTED"}
        watcher, stop_watching = ThreadPoolExecutor(max_workers=1), Event()
        self.cleanup.callback(watcher.shutdown)
        self.cleanup.callback(stop_watching.set)
        with LoadedShards(self, "r1", workers=6) as table, LoadedTopic(self, "r1", workers=6) as topic:
            loads = dict(table=table, topic=topic)
            self.start_skipper()
            self.skipper.mode("auto")
            if fault == "freeze":
                for node in lost:
                    self.cleanup.callback(lambda node=node: node.unfreeze() if node.is_alive() else None)
            lost_groups = {int(item["VDiskId"]["GroupID"]) for _, item in self.whiteboard(lost, "vdiskinfo", "VDiskStateInfo")}
            assert lost_groups, "No groups found in the pile to be lost"
            before = eventually(lambda: self.leaders(survivors), "leaders of the surviving piles", timeout=30)
            eventually(lambda: all(load.ready(require_fresh=True) for load in loads.values()),
                       "fresh writes before secondary loss", timeout=15)
            totals = self.wait_totals(survivors)
            failures = {name: Counter(load.failures) for name, load in loads.items()}
            watching = watcher.submit(self.watch_held, survivors, stop_watching)
            since, started = datetime.now(timezone.utc), time.monotonic()
            with ThreadPoolExecutor(max_workers=len(lost)) as executor:
                list(executor.map(lambda node: node.freeze() if fault == "freeze" else daemon.Daemon.kill(node), lost))

            state = self.wait_snapshot(
                lambda state: state["view"] and {pile["name"]: pile["state"] for pile in state["view"]["piles"]} == expected,
                "only the lost secondary disconnected", timeout=60)
            committed = time.monotonic()
            eventually(lambda: all(load.first_ack_after(committed) and load.ready(require_fresh=True)
                                   for load in loads.values()), "fresh writes from every worker after the failover")

            def survived():
                leaders = self.leaders(survivors)
                return leaders if before.keys() <= leaders.keys() else None

            after = eventually(survived, "all leaders of the surviving piles active again")
            pauses = {name: load.longest_pauses(started) for name, load in loads.items()}
            fresh = {name: load.first_ack_after(committed)[1] - started for name, load in loads.items()}
            stop_watching.set()
            held = {name: value - totals[name] for name, value in self.wait_totals(survivors).items()}

        report = self.report(fault, since, int(state["view"]["generation"]), lost_groups, survivors, before, after)
        report.update(
            failover_wait_ms=self.failover_wait_ms,
            committed_seconds=committed - started,
            first_fresh_ack_seconds=fresh,
            longest_pauses_seconds=pauses,
            failed_requests={name: dict(load.failures - failures[name]) for name, load in loads.items()},
            wait_counters=held,
            peak_on_node=watching.result())
        (self.output / "surviving_tablets.json").write_text(json.dumps(report, indent=2))
        self.logger.info("Surviving tablets: %s", {name: value for name, value in report.items() if name != "details"})
        for pile in ("r1", "r2"):
            for load in loads.values():
                load.verify(pile)
            self.check_data(pile)
        self.write_after_fault("r1")
        assert bool(held["ErrorsHeld"]) == bool(self.failover_wait_ms), report


class TestSkipperSecondaryLossTabletsWithWait(TestSkipperSecondaryLossTablets):
    """The same when requests wait for the lost pile to leave data quorum."""

    failover_wait_ms = 20_000


class TestSkipperLiveStorageFailure(RealSkipperCluster):
    erasure = Erasure.NONE
    pile_names = ("r1", "r2")
    nodes_count = 6
    use_in_memory_pdisks = True

    def fail_ram_storage(self, pile):
        paths = [drive["path"] for config in self.configurator.yaml_config["host_configs"]
                 for drive in config["drive"]]
        assert self.use_in_memory_pdisks and paths and all(path.startswith("SectorMap:") for path in paths), paths

        def fail_node(node):
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            base = "http://%s:%d/actors/pdisks/" % (node.host, node.mon_port)
            try:
                with opener.open(base, timeout=5) as response:
                    index = response.read().decode()
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    return []
                raise
            disks = sorted(set(re.findall(r"href=['\"](pdisk\d+)['\"]", index)))
            for disk in disks:
                with opener.open(base + disk, timeout=5) as response:
                    page = response.read().decode()
                assert "SectorMap" in page and "stopPDisk" in page, (node.node_id, disk)
                request = urllib.request.Request(base + disk, data=b"stopPDisk=", headers={
                    "Content-Type": "application/x-www-form-urlencoded"})
                with opener.open(request, timeout=10) as response:
                    assert response.status == 200, (node.node_id, disk, response.status)
                    response.read()
            return [(node.node_id, disk) for disk in disks]

        nodes = self.pile_nodes[pile]
        with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
            failed = [disk for disks in executor.map(fail_node, nodes) for disk in disks]
        assert failed, "No active RAM PDisk found in %s" % pile
        self.logger.info("Injected DeviceIoError into RAM PDisks: %s", failed)

    @pytest.mark.parametrize("prepare_fallback", (False, True), ids=("auto_before_fault", "fallback_before_auto"))
    def test_primary_storage_error_fails_over_with_live_nodes(self, prepare_fallback):
        self.create_data()
        before = self.start_skipper()
        if not prepare_fallback:
            self.skipper.mode("auto")
        generation = int(before["view"]["generation"])
        pids = {node_id: node.pid for node_id, node in self.cluster.nodes.items()}
        started = time.monotonic()
        self.fail_ram_storage("r1")
        self.check_processes(pids)
        # Storage failure does not remove node quorum. Capture the primary's
        # own report before the automatic commit changes the participating set.
        report = state_rpc(self.pile_nodes["r1"][0])
        assert report.generation == generation and report.pile_connectivity.generation == generation, report
        assert any(p.pile_name == "r1" and p.has_node_quorum for p in report.pile_connectivity.piles), report
        if prepare_fallback:
            # BSC may keep serving RED from memory after disk failure. Restart
            # just that tablet so this case must use the new fallback proof.
            self.restart_bsc("r2")

            def storage_failed(state):
                self.check_processes(pids)
                primary = next((pile for pile in state["piles"] if pile["name"] == "r1"), {})
                return primary.get("verdict") == "FAILED" and primary.get("self_quorum") and any(
                    "PDisk DeviceIoError" in reason for reason in primary.get("reasons", []))

            self.wait_snapshot(storage_failed, "explicit storage proof with live primary quorum",
                               timeout=max(0, 20 - (time.monotonic() - started)))
            self.skipper.mode("auto")
        expected = {"r1": "DISCONNECTED", "r2": "PRIMARY"}

        def committed(state):
            self.check_processes(pids)
            return state["view"] and {pile["name"]: pile["state"] for pile in state["view"]["piles"]} == expected

        state = self.wait_snapshot(committed, "storage failover while every node remains alive",
                                   timeout=max(0, 20 - (time.monotonic() - started)))
        elapsed = time.monotonic() - started
        assert elapsed <= 20, (elapsed, state)
        assert state["controller_boot_id"] == before["controller_boot_id"], state
        attempt = state["last_mutation"]
        assert int(attempt["expected_generation"]) == generation and attempt["update"] == expected, attempt
        self.check_data("r2")
        self.write_after_fault("r2")
        self.check_processes(pids)
        time.sleep(3)
        records = [json.loads(line) for line in (self.skipper.directory / "skipper.log").read_text().splitlines()]
        sends = [record for record in records if record.get("event") == "mutation_sent"]
        assert len(sends) == 1 and int(sends[0]["expected_generation"]) == generation, sends

    def test_storage_error_candidate_is_not_promoted(self):
        self.create_data()
        before = self.start_skipper()
        pids = {node_id: node.pid for node_id, node in self.cluster.nodes.items()}
        self.fail_ram_storage("r2")
        primary = self.pile_nodes["r1"]
        for node in primary:
            self.cleanup.callback(lambda node=node: node.unfreeze() if node.is_alive() else None)
        with ThreadPoolExecutor(max_workers=len(primary)) as executor:
            list(executor.map(lambda node: node.freeze(), primary))
        state = self.wait_snapshot(lambda s: s["decision"]["blocker"] == "NO_CANDIDATE",
                                   "damaged candidate blocks promotion", timeout=30)
        self.skipper.mode("auto")
        until = time.monotonic() + 30
        while time.monotonic() < until:
            self.check_processes(pids)
            assert state["decision"]["blocker"] == "NO_CANDIDATE", state
            assert state["last_mutation"] is None, state
            assert state["view"] and state["view"]["generation"] == before["view"]["generation"], state
            time.sleep(0.25)
            state = self.skipper.state()
