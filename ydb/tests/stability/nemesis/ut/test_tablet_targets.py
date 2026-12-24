from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from ydb.core.protos import msgbus_pb2
from ydb.core.protos.node_whiteboard_pb2 import TTabletStateInfo
from ydb.public.api.protos.draft.ydb_tablet_pb2 import RestartTabletResponse
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.clients.kikimr_client import KiKiMRMessageBusClient
from ydb.tests.library.common.msgbus_types import MessageBusStatus
from ydb.tests.library.common.types import TabletTypes
from ydb.tests.stability.nemesis.internal.nemesis.cluster_entries import _KILL_TABLET_SPECS
from ydb.tests.stability.nemesis.internal.nemesis.runners import cluster_tablets
from ydb.tests.stability.nemesis.internal.nemesis.runners.cluster_tablets import (
    ClusterChangeTabletGroupNemesis, ClusterKillDataShardNemesis,
)
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.discovery import DiscoveredTabletRunner


def single_tablet(tablet_id):
    response = msgbus_pb2.TResponse(Status=MessageBusStatus.MSTATUS_OK)
    response.TabletStateInfo.add(TabletId=tablet_id, Leader=True, State=TTabletStateInfo.Active)
    return response


@pytest.mark.parametrize("actor", [actor for _, actor, _ in _KILL_TABLET_SPECS])
def test_refresh_after_transient_error(actor, monkeypatch):
    runner = actor()
    node = SimpleNamespace(host="localhost", grpc_port=2135)
    monkeypatch.setattr(cluster_tablets, "require_external_cluster", lambda: SimpleNamespace(nodes={1: node}))
    initial, client = Mock(), Mock()
    factory = Mock(side_effect=[initial, client])
    monkeypatch.setattr(cluster_tablets, "kikimr_client_factory", factory)
    initial.tablet_state.side_effect = RuntimeError("offline")
    client.tablet_state.side_effect = [single_tablet(500), RuntimeError("offline"), single_tablet(501)]
    with pytest.raises(RuntimeError, match="offline"):
        runner.inject_fault()
    initial.tablet_kill.assert_not_called()
    runner.inject_fault()
    runner.inject_fault()
    runner.inject_fault()
    assert factory.call_args_list == [
        call("localhost", 2135, retry_count=10),
        call("localhost", 2135, retry_count=1),
    ]
    assert client.tablet_state.call_args_list == [call(runner._tablet_type)] * 3
    assert client.tablet_kill.call_args_list == [
        call(500, assert_success=True), call(500, assert_success=True), call(501, assert_success=True),
    ]


def test_empty_result_clears_cached_leaders():
    runner = ClusterKillDataShardNemesis()
    client = runner._client = Mock()
    follower = single_tablet(501)
    follower.TabletStateInfo[0].Leader = False
    client.tablet_state.side_effect = [single_tablet(500), follower, RuntimeError("offline")]
    runner.inject_fault()
    with pytest.raises(RuntimeError, match="No active"):
        runner.inject_fault()
    with pytest.raises(RuntimeError, match="offline"):
        runner.inject_fault()
    client.tablet_kill.assert_called_once_with(500, assert_success=True)


def test_tablet_state_error_prevents_restart():
    runner = ClusterKillDataShardNemesis()
    client = runner._client = Mock()
    state = client.tablet_state.return_value = single_tablet(500)
    state.Status = MessageBusStatus.MSTATUS_ERROR
    with pytest.raises(RuntimeError):
        runner.inject_fault()
    client.tablet_kill.assert_not_called()


@pytest.mark.parametrize("state", [
    TTabletStateInfo.Deleted, TTabletStateInfo.Stopped, TTabletStateInfo.Terminating, TTabletStateInfo.Created,
])
def test_inactive_leader_is_not_a_restart_target(state):
    runner = ClusterKillDataShardNemesis()
    client = runner._client = Mock()
    response = client.tablet_state.return_value = single_tablet(500)
    tablet = response.TabletStateInfo[0]
    tablet.State = state
    if state == TTabletStateInfo.Deleted:
        tablet.Generation = 0xffffffff
    with pytest.raises(RuntimeError, match="No active"):
        runner.inject_fault()
    client.tablet_kill.assert_not_called()


def test_restart_failure_includes_server_status_and_issues():
    client = Mock()
    response = RestartTabletResponse(status=StatusIds.UNAVAILABLE)
    response.issues.add(message="Tablet 500 is unavailable")
    client.tablet_service.RestartTablet.return_value = response
    with pytest.raises(AssertionError) as error:
        KiKiMRMessageBusClient.tablet_kill(client, 500, assert_success=True)
    assert "UNAVAILABLE" in str(error.value)
    assert "Tablet 500 is unavailable" in str(error.value)


def test_discovery_stops_on_successful_empty_response(monkeypatch):
    client = Mock()
    client.tablet_state.return_value = msgbus_pb2.TResponse(Status=MessageBusStatus.MSTATUS_OK)
    factory = Mock(return_value=client)
    monkeypatch.setattr("ydb.tests.library.clients.kikimr_client.kikimr_client_factory", factory)
    discovery = SimpleNamespace(grpc=["grpc://localhost:2135", "grpc://localhost:2136"])
    runner = DiscoveredTabletRunner(discovery, TabletTypes.FLAT_SCHEMESHARD)
    with pytest.raises(RuntimeError, match="No active"):
        runner.inject_fault()
    factory.assert_called_once_with("localhost", 2135, retry_count=1)
    client.tablet_kill.assert_not_called()


def test_discovery_does_not_repeat_failed_restart(monkeypatch):
    client = Mock()
    client.tablet_state.return_value = single_tablet(500)
    client.tablet_kill.side_effect = RuntimeError("restart failed")
    monkeypatch.setattr("ydb.tests.library.clients.kikimr_client.kikimr_client_factory", Mock(return_value=client))
    discovery = SimpleNamespace(grpc=["grpc://localhost:2135", "grpc://localhost:2136"])
    runner = DiscoveredTabletRunner(discovery, TabletTypes.FLAT_SCHEMESHARD)
    with pytest.raises(RuntimeError, match="restart failed"):
        runner.inject_fault()
    client.tablet_kill.assert_called_once_with(500, assert_success=True)


def test_change_group_refreshes_tablets():
    runner = ClusterChangeTabletGroupNemesis(TabletTypes.FLAT_DATASHARD)
    runner._client = Mock()
    runner._hive = Mock()
    failed = single_tablet(502)
    failed.Status = MessageBusStatus.MSTATUS_ERROR
    runner._client.tablet_state.side_effect = [single_tablet(500), single_tablet(501), failed]
    runner.inject_fault()
    runner.inject_fault()
    runner.inject_fault()
    assert runner._hive.change_tablet_group.call_args_list == [
        call(500, channels=()), call(501, channels=()), call(501, channels=()),
    ]
