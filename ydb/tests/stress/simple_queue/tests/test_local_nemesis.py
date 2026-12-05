# -*- coding: utf-8 -*-
import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import psutil
import pytest
import requests
import yatest.common

from library.python.port_manager import PortManager
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.wardens.fetched_counters import fetch_liveness_counters
from ydb.tests.stability.nemesis.internal.orchestrator.orchestrator_warden_catalog import (
    ORCHESTRATOR_LIVENESS_CHECKS,
    collect_orchestrator_cluster_safety_specs,
)
from ydb.tests.stress.simple_queue.tests.fixtures import SimpleQueueFixture
from ydb.tests.stress.simple_queue.workload import Workload


def liveness_report(cluster):
    counters, unreachable = fetch_liveness_counters(cluster)
    report = {check.name: check.build(cluster, counters).list_of_liveness_violations
              for check in ORCHESTRATOR_LIVENESS_CHECKS}
    report["UnreadableCounters"] = unreachable + [
        f"node {node.node_id}" for node in cluster.nodes.values() if not counters.readable(node)
    ]
    return report


class TestLocalNemesis(SimpleQueueFixture):
    @pytest.fixture
    def local_nemesis(self, setup, tmp_path, request):
        processes = [
            dict(kind="node", ic_port=node.ic_port, executable=node.binary_path,
                 restart=dict(argv=node.command, cwd=node.cwd))
            for node in self.cluster.nodes.values()
        ]
        config = tmp_path / "processes.json"
        config.write_text(json.dumps({"processes": processes}))

        log_path = yatest.common.output_path(f"{request.node.originalname}-nemesis.log")
        with PortManager() as ports, open(log_path, "w") as log:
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
                    assert process.poll() is None, f"Nemesis exited during startup; see {log_path}"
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
                assert process.returncode == 0, f"Nemesis shutdown failed; see {log_path}"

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
        self.check_outcome("simple-queue-nemesis", ok, total, datashard_kills=executed)
        assert executed, operations

    @pytest.mark.parametrize("setup", [dict(erasure=Erasure.BLOCK_4_2)], indirect=True, ids=["block-4-2"])
    def test_suspend_ydbd(self, local_nemesis):
        node = self.cluster.nodes[2]
        processes = {n.node_id: psutil.Process(n.pid) for n in self.cluster.nodes.values()}
        process = processes[node.node_id]
        fault = "SuspendNodeNemesis"
        candidates = requests.get(local_nemesis + "/api/targets", params={"type": fault}, timeout=10)
        candidates.raise_for_status()
        target, = [row["target"] for row in candidates.json()
                   if row["target"]["node_id"] == node.node_id and row["target"]["ic_port"] == node.ic_port]
        url = local_nemesis + "/api/operations"

        with Workload(self.endpoint, self.database, int(self.base_duration), "row") as workload:
            counts = workload.workload_stats.query_counts
            initial_ok, initial_total = counts()
            with ThreadPoolExecutor(max_workers=1) as pool, ExitStack() as cleanup:
                cleanup.callback(workload.stop)
                run = pool.submit(workload.start)
                yatest.common.wait_for(lambda: counts()[0] > initial_ok, timeout=30)
                response = requests.post(url, json=dict(type=fault, target=target, hold_sec=180), timeout=15)
                response.raise_for_status()
                operation_id = response.json()["operation_id"]
                try:
                    yatest.common.wait_for(lambda: process.status() == psutil.STATUS_STOPPED, timeout=20)
                    assert all(p.is_running() and p.status() not in (psutil.STATUS_STOPPED, psutil.STATUS_ZOMBIE)
                               for nid, p in processes.items() if nid != node.node_id)
                    paused_total = counts()[1]
                    yatest.common.wait_for(lambda: counts()[1] > paused_total, timeout=30,
                                           fail_message="No workload query completed during suspension")
                    queries_while_stopped = counts()[1] - paused_total
                    assert process.status() == psutil.STATUS_STOPPED
                finally:
                    requests.post(f"{url}/{operation_id}/restore", timeout=30).raise_for_status()
                yatest.common.wait_for(lambda: process.status() != psutil.STATUS_STOPPED, timeout=20)
                assert process.is_running() and process.status() != psutil.STATUS_ZOMBIE
                resumed_ok, resumed_total = counts()
                run.result()
            ok, total = counts()

        def recovered():
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            operation = next(op for op in response.json()["operations"] if op["operation_id"] == operation_id)
            assert operation["execution"]["status"] not in ("failed", "unknown"), operation
            return operation["state"] == "recovered" and operation["execution"]["status"] == "succeeded"

        yatest.common.wait_for(recovered, timeout=120, fail_message=f"Operation {operation_id} did not recover")
        self.check_outcome("simple-queue-suspend", ok - initial_ok, total - initial_total,
                           operation_id=operation_id, node_id=node.node_id, pid=process.pid, ic_port=node.ic_port,
                           queries_while_stopped=queries_while_stopped, queries_after_resume=total - resumed_total)
        assert ok > resumed_ok, "No successful workload query after the process resumed"

    def check_outcome(self, report_name, ok, total, **fault):
        safety = {check.name: check.build_warden().list_of_safety_violations()
                  for check in collect_orchestrator_cluster_safety_specs(self.cluster)}
        deadline = time.monotonic() + 60
        liveness = liveness_report(self.cluster)
        while any(liveness.values()) and time.monotonic() < deadline:
            time.sleep(2)
            liveness = liveness_report(self.cluster)

        report = dict(**fault, successful_queries=ok, total_queries=total,
                      safety=safety, liveness=liveness)
        Path(yatest.common.output_path(f"{report_name}.json")).write_text(json.dumps(report, indent=2))
        assert 2 * ok > total, report
        assert safety and not any(safety.values()), report
        assert not any(liveness.values()), report
