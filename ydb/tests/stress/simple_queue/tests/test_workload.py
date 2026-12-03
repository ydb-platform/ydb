# -*- coding: utf-8 -*-
import json
import os
import subprocess
import threading
import time
import traceback
from pathlib import Path

import pytest
import requests
import yatest.common

from library.python.port_manager import PortManager
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.library.wardens.fetched_counters import fetch_liveness_counters
from ydb.tests.stability.nemesis.internal.orchestrator.orchestrator_warden_catalog import (
    ORCHESTRATOR_LIVENESS_CHECKS,
    collect_orchestrator_cluster_safety_specs,
)
from ydb.tests.stress.simple_queue.workload import Workload


def liveness_report(cluster):
    counters, unreachable = fetch_liveness_counters(cluster)
    report = {check.name: check.build(cluster, counters).list_of_liveness_violations
              for check in ORCHESTRATOR_LIVENESS_CHECKS}
    report["UnreadableCounters"] = unreachable + [
        f"node {node.node_id}" for node in cluster.nodes.values() if not counters.readable(node)
    ]
    return report


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, request):
        yield from self.setup_cluster(
            extra_feature_flags=[
                "enable_add_colums_with_defaults",
                "enable_table_cache_modes",
                "enable_set_drop_default_value",
                "enable_forced_compactions",
            ],
            table_service_config={
                "allow_olap_data_query": True,
                "enable_batch_updates": True,
            },
            **getattr(request, "param", {}),
        )

    def _dead_nodes(self):
        return [node_id for node_id, node in self.cluster.nodes.items() if not node.is_alive()]

    @pytest.mark.parametrize('mode', ['row', 'column'])
    def test(self, mode: str):
        duration = int(self.base_duration)
        errors = []

        stop_event = threading.Event()

        def run_workload():
            try:
                with Workload(self.endpoint, self.database, duration, mode, stop_event=stop_event) as workload:
                    workload.start()
            except Exception:
                errors.append(traceback.format_exc())

        thread = threading.Thread(target=run_workload, name="workload", daemon=True)
        thread.start()
        deadline = time.time() + duration + 300
        cluster_dead = []
        try:
            while time.time() < deadline and thread.is_alive():
                cluster_dead = self._dead_nodes()
                if cluster_dead:
                    break
                time.sleep(2)
        finally:
            stop_event.set()
            thread.join(timeout=120)

        if not cluster_dead:
            cluster_dead = self._dead_nodes()

        problems = []
        if cluster_dead:
            problems.append("cluster node(s) died during '{}' workload (VERIFY/crash?): nodes={}".format(mode, cluster_dead))
        if thread.is_alive():
            problems.append("workload thread did not finish (hang?)")
        if errors:
            problems.append("workload thread(s) failed:\n" + "\n\n".join(errors))
        assert not problems, "\n\n".join(problems)

    @pytest.fixture
    def local_nemesis(self, setup, tmp_path):
        processes = [
            dict(kind="node", ic_port=node.ic_port, executable=node.binary_path,
                 restart=dict(argv=node.command, cwd=node.cwd))
            for node in self.cluster.nodes.values()
        ]
        config = tmp_path / "processes.json"
        config.write_text(json.dumps({"processes": processes}))

        with PortManager() as ports, open(yatest.common.output_path("simple-queue-nemesis.log"), "w") as log:
            port = ports.get_port()
            url = f"http://127.0.0.1:{port}"
            process = subprocess.Popen(
                [yatest.common.binary_path("ydb/tests/stability/nemesis/nemesis"), "run",
                 "--app-host", "127.0.0.1", "--app-port", str(port),
                 "--cluster-endpoint", self.mon_endpoint, "--local-process-config", str(config)],
                env=dict(os.environ, NEMESIS_MON_PORT=str(ports.get_port()), NEMESIS_INSTALL_ROOT=str(tmp_path)),
                stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                def ready():
                    assert process.poll() is None, "Nemesis exited during startup; see simple-queue-nemesis.log"
                    try:
                        return requests.get(url + "/health", timeout=2).ok
                    except requests.ConnectionError:
                        return False

                yatest.common.wait_for(ready, timeout=60)
                yield url
            finally:
                process.terminate()
                try:
                    process.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise
                assert process.returncode == 0, "Nemesis shutdown failed; see simple-queue-nemesis.log"

    @pytest.mark.parametrize("setup", [dict(nodes=2, erasure=Erasure.NONE)], indirect=True, ids=["two-local-nodes"])
    def test_local_nemesis(self, local_nemesis):
        with Workload(self.endpoint, self.database, int(self.base_duration), "row") as workload:
            initial_ok, initial_total = workload.workload_stats.query_counts()
            profile = dict(enabled=["KillDataShardNemesis"], base_interval=10, jitter=0)
            requests.post(local_nemesis + "/api/scheduler/start", json=profile, timeout=15).raise_for_status()
            try:
                workload.start()
                response = requests.get(local_nemesis + "/api/operations", timeout=10)
                response.raise_for_status()
                operations = response.json()["operations"]
            finally:
                requests.post(local_nemesis + "/api/scheduler/stop", timeout=30).raise_for_status()
            ok, total = workload.workload_stats.query_counts()

        executed = sum(op["type"] == "KillDataShardNemesis" and op["execution"]["status"] == "succeeded"
                       for op in operations)
        ok, total = ok - initial_ok, total - initial_total
        safety = {check.name: check.build_warden().list_of_safety_violations()
                  for check in collect_orchestrator_cluster_safety_specs(self.cluster)}
        deadline = time.monotonic() + 60
        liveness = liveness_report(self.cluster)
        while any(liveness.values()) and time.monotonic() < deadline:
            time.sleep(2)
            liveness = liveness_report(self.cluster)

        report = dict(datashard_kills=executed, successful_queries=ok, total_queries=total,
                      safety=safety, liveness=liveness)
        Path(yatest.common.output_path("simple-queue-nemesis.json")).write_text(json.dumps(report, indent=2))
        assert executed, operations
        assert 2 * ok > total, report
        assert safety and not any(safety.values()), report
        assert not any(liveness.values()), report
