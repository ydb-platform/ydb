from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

from ydb.tests.stability.nemesis.internal.agent.nemesis.runner import NemesisManager
from ydb.tests.stability.nemesis.internal.nemesis.runners import bridge_pile as bridge
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.runtime_topology import bridge_ready


@pytest.mark.parametrize("reply", [False, TimeoutError("deadline exceeded")])
def test_agent_reports_failed_rejoin_until_drain_can_restore(monkeypatch, reply):
    nodes = {i: SimpleNamespace(host=name, bridge_pile_id=i, bridge_pile_name=name)
             for i, name in enumerate(("r1", "r2"))}
    client = Mock(per_pile_state=[SimpleNamespace(pile_name="r2", state=bridge.PileState.DISCONNECTED)])
    client.rejoin.side_effect = [reply, reply, True]
    monkeypatch.setattr(bridge, "require_external_cluster", lambda: SimpleNamespace(nodes=nodes))
    monkeypatch.setattr(bridge, "_create_bridge_clients", lambda *_: {0: client})
    monkeypatch.setattr(bridge, "_resolve_local_host", lambda: ("r2", "r2"))
    monkeypatch.setattr(bridge, "_resolve_hostname_to_ipv6", lambda _: "2001:db8::1")
    monkeypatch.setattr(bridge, "subprocess", Mock())
    runner = bridge.ClusterBridgePileRouteUnreachableNemesis(duration=0)
    manager = NemesisManager()
    name = "BridgePileRouteUnreachableNemesis"
    process = manager.start_process(name, runner)
    assert manager.shutdown()["unrestored"] == [name]
    result = manager.get_result(process["id"])
    assert (result["status"], result["ret_code"]) == ("error", 1)
    assert "Failed to rejoin pile r2" in result["error"]
    assert manager.shutdown()["status"] == "ok"
    assert client.rejoin.call_count == 3


def test_one_sided_rejoin_is_still_pending(monkeypatch):
    nodes = {i: SimpleNamespace(bridge_pile_id=i, bridge_pile_name=name) for i, name in enumerate(("r1", "r2"))}
    views = {i: Mock(per_pile_state=[SimpleNamespace(pile_name="r2", state=state)])
             for i, state in enumerate((bridge.PileState.NOT_SYNCHRONIZED, bridge.PileState.DISCONNECTED))}
    monkeypatch.setattr(bridge, "require_external_cluster", lambda: SimpleNamespace(nodes=nodes))
    monkeypatch.setattr(bridge, "_create_bridge_clients", lambda *_: views)
    runner = bridge.ClusterBridgePileRouteUnreachableNemesis()
    runner._pending_rejoin = 1
    with pytest.raises(RuntimeError, match="r2 reports DISCONNECTED"):
        runner._finish_rejoin()
    views[1].per_pile_state[0].state = bridge.PileState.NOT_SYNCHRONIZED
    runner._finish_rejoin()
    assert runner._pending_rejoin is None


def cluster_view(version):
    info = {"Piles": [
        {"Name": "r1", "State": "PRIMARY", "GroupStatuses": {"FULL": 3}},
        {"Name": "r2", "State": "SYNCHRONIZED", "GroupStatuses": {"FULL": 3}},
    ]}
    if version != 8:
        info.update(BridgeDatabasesComplete=True, BridgeDatabases="3",
                    DatabaseCountsBySyncStatus={"SYNCED": "2", "NOT_REQUIRED": "1", "SYNCING": "0"})
    return {"Version": version, "NodesTotal": 6, "NodesAlive": 6, "BridgeInfo": info}


def check_views(*views):
    nodes = {i: SimpleNamespace(bridge_pile_id=i // 2, viewer_url=f"http://n{i}") for i in range(4)}
    get = Mock(side_effect=[v if isinstance(v, Exception) else Mock(json=Mock(return_value=v)) for v in views])
    ready = bridge_ready(SimpleNamespace(nodes=nodes), {0: "r1", 1: "r2"}, None, get=get)
    return ready, [call.args[0] for call in get.call_args_list]


@pytest.mark.parametrize("version", [8, 12])
def test_bridge_requires_both_piles_to_agree(version):
    view = cluster_view(version)
    assert check_views(view, view)[0]
    other = cluster_view(version)
    other["BridgeInfo"]["Piles"][1]["State"] = "NOT_SYNCHRONIZED"
    assert not check_views(view, other)[0]
    other["BridgeInfo"]["Piles"][1]["State"] = "PRIMARY"
    other["BridgeInfo"]["Piles"][0]["State"] = "SYNCHRONIZED"
    assert not check_views(view, other)[0]
    assert not check_views(view, dict(view, NodesAlive=5))[0]


@pytest.mark.parametrize("statuses", [{}, {"FULL": 0}, {"FULL": 2}, {"FULL": 2, "PARTIAL": 1}])
def test_legacy_bridge_requires_complete_matching_storage(statuses):
    other = cluster_view(8)
    other["BridgeInfo"]["Piles"][1]["GroupStatuses"] = statuses
    assert not check_views(cluster_view(8), other)[0]


def test_bridge_never_downgrades_incomplete_or_mixed_views():
    legacy = cluster_view(8)
    modern = cluster_view(12)
    assert not check_views(legacy, modern)[0]
    for version in (None, 12):
        assert not check_views(dict(legacy, Version=version))[0]
    legacy["BridgeInfo"]["BridgeDatabasesComplete"] = False
    assert not check_views(legacy)[0]
    modern["BridgeInfo"]["DatabaseCountsBySyncStatus"]["SYNCING"] = "1"
    assert not check_views(modern)[0]
    modern["BridgeInfo"].pop("BridgeDatabasesComplete")
    assert not check_views(modern)[0]


@pytest.mark.parametrize("missing", [requests.ReadTimeout(), {"NodesTotal": 6}, {"NodesAlive": 6}])
def test_bridge_retries_only_missing_data_within_pile(missing):
    view = cluster_view(12)
    ready, urls = check_views(missing, view, view)
    assert ready and urls == [f"http://n{i}/viewer/cluster" for i in range(3)]
    assert not check_views(missing, missing)[0]
    ready, urls = check_views(dict(view, NodesAlive=5), view, view)
    assert not ready and len(urls) == 1
