from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ydb.tests.stability.nemesis.internal.agent.nemesis.runner import NemesisManager
from ydb.tests.stability.nemesis.internal.nemesis.runners import bridge_pile as bridge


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
