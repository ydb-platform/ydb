"""Failure budgets and recovery on two block-4-2 piles sharing an agent."""
import io
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ydb.tests.stability.nemesis.internal.nemesis.chaos_dispatch import dispatch
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.boundary_scheduler import BoundaryNemesisScheduler
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.chaos_target import ChaosTarget, TargetKind
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.cluster_inventory import ClusterInventory, NodeInfo, SlotInfo
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.failure_model import (
    ClusterTopologyModel, FailureModelConfigError, FailureModelGuard, GuardMode, ImpactScope,
)
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.fault_engine import FaultEngine, FaultRejected
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.metrics import NemesisMetrics
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.recovery_probe import RecoveryProbe
from ydb.tests.tools.nemesis.library import monitor


def test_disk_failure_domains():
    hosts = [{"name": f"h{i}", "host_config_id": 1, "location": {
        "rack": "r", "data_center": "dc", "bridge_pile_name": str(i // 2),
    }} for i in range(4)]
    config = {"erasure": "block-4-2", "fail_domain_type": "disk", "hosts": hosts,
              "bridge_config": {"piles": [{"name": "0"}, {"name": "1"}]}}
    with pytest.raises(FailureModelConfigError, match="no configured drives"):
        ClusterTopologyModel(document={"config": config})
    config["host_configs"] = [{"host_config_id": 1, "drive": [{"path": f"/d{i}"} for i in range(6)]}]
    topology = ClusterTopologyModel(document={"config": config})
    nodes = [NodeInfo(i + 1, f"h{i}", 19001, "r", "dc", i // 2) for i in range(4)]
    inventory = ClusterInventory(topology, resources=nodes)
    guard = FailureModelGuard(topology, inventory=inventory)
    node = inventory.entities(TargetKind.NODE)[0]
    dc = ChaosTarget.for_datacenter("h0", "dc")
    domains = guard.footprint_for(node, ImpactScope.NODE).racks
    assert len(domains) == 6 and not guard.filter_safe([node], ImpactScope.NODE)
    assert len(guard.footprint_for(dc, ImpactScope.DATACENTER).racks) == 24
    assert not guard.reserve(guard.footprint_for(dc, ImpactScope.DATACENTER))
    disks = inventory.entities(TargetKind.DISK)
    assert len(disks) == 24
    for offset in (0, 12):
        for i in range(3):
            disk = disks[offset + i]
            fp = guard.footprint_for(disk, ImpactScope.DISK)
            assert len(fp.racks) == 1 and (fp.racks <= domains) == (offset == 0)
            assert bool(guard.reserve(fp, disk.identity_key())) == (i < 2)


@pytest.fixture
def cluster():
    hosts, nodes, slots = [], {}, {}
    for pile in (0, 1):
        for rack in range(3):
            node_id = 10 * pile + rack + 1
            location = {"rack": str(rack), "data_center": "dc", "bridge_pile_name": str(pile)}
            hosts.append({"name": f"host-{node_id}", "location": location})
            nodes[node_id] = NodeInfo(node_id, "localhost", 19000 + node_id, str(rack), "dc", pile)
        for index in range(10 * (pile + 1)):
            idx = 100 * pile + index
            slots[idx] = SlotInfo(idx, "localhost", 20000 + idx, 1000 + idx, "0", "dc", pile)
    topology = ClusterTopologyModel(document={
        "erasure": "block-4-2", "hosts": hosts, "bridge_config": {"piles": [{"name": "0"}, {"name": "1"}]},
    })
    inventory = SimpleNamespace(nodes=nodes, slots=slots)
    return FailureModelGuard(topology, total_slots=len(slots), inventory=inventory), inventory


def slot_target(inventory, pile, index):
    s = inventory.slots[pile * 100 + index]
    return ChaosTarget.for_slot(s.host, slot_idx=s.slot_idx, node_id=s.node_id, ic_port=s.ic_port)


@pytest.mark.parametrize("scope, limits", [(ImpactScope.DISK, (2, 2)), (ImpactScope.SLOT, (3, 6))])
def test_budgets_are_independent_per_pile(cluster, scope, limits):
    guard, inventory = cluster

    def reserve(pile, index):
        if scope == ImpactScope.SLOT:
            target = slot_target(inventory, pile, index)
        else:
            node = inventory.nodes[10 * pile + index + 1]
            target = ChaosTarget.for_disk(node.host, node_id=node.node_id, ic_port=node.ic_port, disk_path="/disk")
        return guard.reserve(guard.footprint_for(target, scope), target.identity_key(), target=target)

    leases = [[reserve(pile, i) for i in range(limit)] for pile, limit in enumerate(limits)]
    assert all(all(group) for group in leases)
    assert all(reserve(pile, limit) is None for pile, limit in enumerate(limits))
    guard.release(leases[0][0])
    assert reserve(0, limits[0])
    assert reserve(1, limits[1]) is None


def setup_engine(cluster, send=None):
    guard, inventory = cluster
    now = [100.]
    reporter = SimpleNamespace(last_results={}, last_update=100.)
    membership = {s.node_id: s.bridge_pile_id for s in inventory.slots.values()}
    probe = RecoveryProbe(guard=guard, hc_source=reporter, clock=lambda: now[0],
                          min_hold_sec=0, node_piles_source=lambda: dict(membership))
    delivered = []
    mon = monitor.Monitor()
    metrics = NemesisMetrics(mon=mon)
    engine = FaultEngine(
        metrics=metrics,
        guard=guard, inventory=inventory, recovery_probe=probe,
        plan_inject=lambda n, t: [dispatch(n, t, "inject", {})],
        plan_extract=lambda n, t: [dispatch(n, t, "extract", {})],
        dispatch=send or (lambda c: delivered.append(c)),
        scope_for=lambda n: ImpactScope.SLOT, kind_for=lambda n: TargetKind.SLOT,
        mode_for=lambda n: GuardMode.FULL,
        recovery_mode_for=lambda n: "self",
        recovery_sec_for=lambda n: 60)

    def publish(ids):
        now[0] += 1
        reporter.last_update = now[0]
        reporter.last_results = {"localhost": {"self_check_result": "GOOD", "database_status": [
            {"compute": {"nodes": [{"id": str(i), "pools": [{"name": "System"}]} for i in ids]}}
        ]}}
    publish(list(membership))
    return SimpleNamespace(
        engine=engine, guard=guard, inventory=inventory, probe=probe, metrics=metrics, mon=mon,
        membership=membership, publish=publish, delivered=delivered)


def test_manual_and_scheduler_compete_for_one_budget(cluster):
    e = setup_engine(cluster)

    def inject(i):
        try:
            e.engine.inject("slot", slot_target(e.inventory, 0, i),
                            source="manual" if i % 2 else "boundary")
            return True
        except FaultRejected:
            return False
    with ThreadPoolExecutor(max_workers=6) as pool:
        assert sum(pool.map(inject, range(10))) == 3
    assert len(e.delivered) == 3
    assert e.guard.snapshot()["piles"]["1"]["impaired_slots"] == 0


def test_other_pile_growth_cannot_confirm_recovery_and_new_runtime_id_can(cluster):
    e = setup_engine(cluster)
    t = slot_target(e.inventory, 0, 0)
    e.engine.inject("slot", t)
    del e.membership[t.node_id]
    e.membership[9000] = 1  # replaces total count but not the affected pile
    e.publish(e.membership)
    e.probe.tick()
    assert e.guard.snapshot()["piles"]["0"]["impaired_slots"] == 1
    e.membership[9001] = 0  # restarted slot has a new runtime id
    e.publish(e.membership)
    e.probe.tick()
    assert e.guard.snapshot()["tracked_executions"] == 0


def test_whole_pile_lease_survives_ticks_and_sync_lag(cluster):
    finished, synchronized = False, False
    e = setup_engine(cluster, send=lambda cmd: lambda: "finished" if finished else "running")
    targets = [ChaosTarget.for_pile("localhost", p) for p in (0, 1)]
    e.inventory.entities = lambda kind: targets
    e.engine._scope_for = lambda _: ImpactScope.PILE
    e.engine._kind_for = lambda _: TargetKind.PILE
    e.engine._bridge_ready = lambda: synchronized
    scheduler = BoundaryNemesisScheduler(guard=e.guard, inventory=e.inventory, recovery_probe=e.probe, engine=e.engine,
                                         scope_for=e.engine._scope_for, kind_for=e.engine._kind_for,
                                         mode_for=e.engine._mode_for, enabled_types=["bridge"])
    assert scheduler.tick() == 0
    stats = scheduler.status()["injection_statistics"]["bridge"]
    assert stats["selected"] == stats["rejected"] == stats["recovery_unavailable"] == 1
    assert stats["started"] == 0 and stats["bridge_not_ready"] == 1
    assert e.metrics.recent_events(1)[0]["reason"] == "bridge_not_ready"
    assert sensor(e.mon, "bridge", "Rejected", reason="bridge_not_ready") == 1
    synchronized = True
    assert scheduler.tick() == 1
    e.probe.tick()
    assert scheduler.tick() == 0
    finished, synchronized = True, False
    e.engine.poll_executions()
    e.publish(e.membership)
    e.probe.tick()
    assert scheduler.tick() == 0 and e.engine.operations()[0]["state"] == "recovering"
    synchronized = True
    e.probe.tick()
    assert e.engine.operations()[0]["state"] == "recovering"  # missing storage evidence
    views = e.probe._hc_source.last_results
    view = views.pop("localhost")
    views["single-hc-endpoint"] = view
    disks = [{"id": f"{nid}-1", "overall": "GREEN"} for nid in e.inventory.nodes]
    view["database_status"][0]["storage"] = {"pools": [{"groups": [{"vdisks": disks}]}]}
    e.probe.tick()
    assert e.engine.operations()[0]["state"] == "recovered" and scheduler.tick() == 1


def test_injection_statistics_outlive_history_and_exclude_manual(cluster):
    e = setup_engine(cluster)
    e.engine._mode_for = lambda _: GuardMode.BYPASS
    target = slot_target(e.inventory, 0, 0)
    for _ in range(105):
        e.engine.inject("tablet", target)
    e.engine.inject("tablet", target, source="manual")
    stats = e.metrics.injection_statistics(["tablet", "unused"])
    assert len(e.engine.operations()) == 100
    assert stats["tablet"]["selected"] == stats["tablet"]["started"] == stats["tablet"]["succeeded"] == 105
    assert not any(stats["unused"].values())
    assert sensor(e.mon, "tablet", "Succeeded") == 105
    assert sensor(e.mon, "tablet", "Succeeded", source="manual") == 1


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_statistics_count_one_fanout_and_wait_for_receipts(cluster, outcome):
    results = iter(["finished", "unknown", "running", outcome])
    e = setup_engine(cluster, send=lambda cmd: lambda: next(results))
    e.engine._plan_inject = lambda n, t: [dispatch(n, t, "inject", {}) for _ in range(2)]
    e.engine.inject("slot", slot_target(e.inventory, 0, 0))
    for _ in range(2):
        e.engine.poll_executions()
        stats = e.metrics.injection_statistics([])["slot"]
        assert stats["pending"] == stats["started"] == 1
        assert stats["succeeded"] == stats["failed"] == 0
    e.engine.poll_executions()
    e.engine.poll_executions()
    stats = e.metrics.injection_statistics([])["slot"]
    assert stats["pending"] == 0
    assert stats["succeeded"] == int(outcome == "finished")
    assert stats["failed"] == int(outcome == "error")
    assert sensor(e.mon, "slot", "Failed", reason="agent") == stats["failed"]
    assert sensor(e.mon, "slot", "Started") == 1
    assert sensor(e.mon, "slot", "Pending") == 0


def test_statistics_count_failed_delivery_once_and_ignore_previous_run(cluster):
    sends = iter([lambda: "finished", False, lambda: "finished", lambda: "running"])
    e = setup_engine(cluster, send=lambda cmd: next(sends))
    e.engine._plan_inject = lambda n, t: [dispatch(n, t, "inject", {}) for _ in range(2)]
    with pytest.raises(RuntimeError, match="dispatch failed"):
        e.engine.inject("slot", slot_target(e.inventory, 0, 0))
    e.engine.poll_executions()
    stats = e.metrics.injection_statistics([])["slot"]
    assert stats["selected"] == stats["started"] == stats["failed"] == 1
    assert stats["pending"] == stats["succeeded"] == 0
    assert sensor(e.mon, "slot", "Failed", reason="dispatch") == 1
    e.engine.inject("slot", slot_target(e.inventory, 0, 1))
    e.metrics.begin_scheduler_run(["slot"])
    e.engine.poll_executions()
    assert not any(e.metrics.injection_statistics(["slot"])["slot"].values())


def sensor(mon, name, suffix, source="boundary", **labels):
    labels.update(component="nemesis_orchestrator", nemesis=name, source=source, name="NemesisInjection" + suffix)
    # Inspect the exported registry. Looking up a counter can create a new series.
    rows = json.loads(monitor.encoder.dumps(mon.registry, format="json"))["sensors"]
    values = [row["value"] for row in rows if row["labels"] == labels]
    assert len(values) == 1
    return values[0]


def test_late_receipt_updates_monium_only(cluster):
    results = iter(["finished", "running", "error"])
    e = setup_engine(cluster, send=lambda cmd: lambda: next(results))
    e.engine.inject("slot", slot_target(e.inventory, 0, 0))
    e.metrics.begin_scheduler_run(["slot"])
    e.engine.inject("slot", slot_target(e.inventory, 0, 1))
    e.engine.poll_executions()
    stats = e.metrics.injection_statistics([])["slot"]
    assert stats["succeeded"] == 0 and stats["pending"] == 1
    assert sensor(e.mon, "slot", "Succeeded") == sensor(e.mon, "slot", "Pending") == 1
    e.engine.poll_executions()
    stats = e.metrics.injection_statistics([])["slot"]
    assert stats["failed"] == 1 and stats["pending"] == stats["succeeded"] == 0
    assert sensor(e.mon, "slot", "Selected") == 2 and stats["selected"] == 1


def test_scheduler_stop_allure_and_monium_share_sensors(cluster, monkeypatch):
    from flask import Flask
    from ydb.tests.library.stability import deploy
    from ydb.tests.stability.nemesis.routers import orchestrator_router as router

    e = setup_engine(cluster)
    e.engine._mode_for = lambda _: GuardMode.BYPASS
    target = slot_target(e.inventory, 0, 0)
    scheduler = BoundaryNemesisScheduler(guard=e.guard, inventory=e.inventory, engine=e.engine,
                                         enabled_types=["tablet", "unused"])
    monkeypatch.setattr(monitor, "_MONITOR", e.mon)
    monkeypatch.setattr(router, "nemesis_scheduler", scheduler)
    app = Flask(__name__)
    app.register_blueprint(router.blueprint)
    client = app.test_client()
    # The test controls choices so only the start/stop lifecycle runs in the thread.
    monkeypatch.setattr(scheduler, "_run", scheduler._stop.wait)
    for count in (2, 1):
        assert client.post("/api/scheduler/start", json={}).json["status"] == "ok"
        for _ in range(count):
            e.engine.inject("tablet", target)
        assert client.post("/api/scheduler/start", json={}).json["status"] == "ok"
        response = client.post("/api/scheduler/stop")
        monkeypatch.setattr(deploy.urllib.request, "urlopen", lambda *a, **kw: io.BytesIO(response.data))
        attach = Mock()
        monkeypatch.setattr(deploy.allure, "attach", attach)
        harness = SimpleNamespace(_get_orchestrator_endpoint=lambda: "http://localhost")
        assert deploy.StressUtilDeployer._set_schedules_enabled(harness, False, [])
        attach.assert_called_once()
        stats = json.loads(attach.call_args.args[0])
        assert stats == response.json["scheduler"]["injection_statistics"]
        assert stats["tablet"]["succeeded"] == count and not any(stats["unused"].values())
    rows = monitor.app.test_client().get("/sensors").json["sensors"]
    values = {row["labels"]["name"]: row["value"] for row in rows
              if row["labels"].get("nemesis") == "tablet" and row["labels"].get("source") == "boundary"}
    assert values["NemesisInjectionSelected"] == values["NemesisInjectionSucceeded"] == 3
    assert values["NemesisInjectionPending"] == 0


def test_planning_errors_and_rejections_never_start_dispatch(cluster):
    e = setup_engine(cluster)
    target = slot_target(e.inventory, 0, 0)
    e.engine._plan_inject = Mock(side_effect=[[], ValueError("invalid plan")])
    with pytest.raises(FaultRejected):
        e.engine.inject("slot", target)
    with pytest.raises(ValueError):
        e.engine.inject("slot", target)
    stats = e.metrics.injection_statistics([])["slot"]
    assert stats["selected"] == 2 and stats["started"] == 0
    assert stats["rejected"] == sensor(e.mon, "slot", "Rejected", reason="admission") == 1
    assert stats["failed"] == sensor(e.mon, "slot", "Failed", reason="planning") == 1
    assert not e.delivered
