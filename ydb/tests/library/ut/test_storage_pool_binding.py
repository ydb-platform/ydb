from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ydb.core.protos import flat_tx_scheme_pb2 as scheme, msgbus_pb2 as msgbus
from ydb.tests.library.clients.kikimr_client import KiKiMRMessageBusClient
from ydb.tests.library.common.msgbus_types import MessageBusStatus as Status
from ydb.tests.library.harness.kikimr_runner import KiKiMR


POOLS = {'pool': 'hdd'}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr('time.sleep', lambda seconds: None)
    client = KiKiMRMessageBusClient.__new__(KiKiMRMessageBusClient)
    client._channel = Mock()
    client.invoke = Mock()
    return client


def accepted():
    response = msgbus.TResponse(Status=Status.MSTATUS_INPROGRESS)
    response.FlatTxId.TxId = 42
    response.FlatTxId.SchemeShardTabletId = 17
    return response


def test_rejected_proposal_is_retried_but_accepted_transaction_is_only_polled(client):
    client.invoke.side_effect = [
        msgbus.TResponse(Status=Status.MSTATUS_ERROR, SchemeStatus=scheme.StatusNotAvailable),
        accepted(),
        msgbus.TResponse(Status=Status.MSTATUS_TIMEOUT),
        msgbus.TResponse(Status=Status.MSTATUS_INPROGRESS),
        msgbus.TResponse(Status=Status.MSTATUS_OK),
    ]
    result = client.bind_storage_pools('Root', POOLS, token='auth')
    assert result.Status == Status.MSTATUS_OK
    calls = client.invoke.call_args_list
    assert [call.args[1] for call in calls] == ['SchemeOperation'] * 2 + ['SchemeOperationStatus'] * 3
    for call in calls:
        assert call.args[0].SecurityToken == 'auth'
    for call in calls[2:]:
        assert call.args[0].FlatTxId == accepted().FlatTxId


def test_immediate_success_does_not_poll(client):
    client.invoke.return_value = msgbus.TResponse(Status=Status.MSTATUS_OK)
    client.bind_storage_pools('Root', POOLS)
    assert client.invoke.call_count == 1


@pytest.mark.parametrize('during_poll', [False, True])
def test_permanent_error_is_reported(client, during_poll):
    failure = msgbus.TResponse(Status=Status.MSTATUS_ERROR, ErrorReason='permission denied')
    client.invoke.side_effect = [accepted(), failure] if during_poll else [failure]
    with pytest.raises(RuntimeError, match='permission denied'):
        client.bind_storage_pools('Root', POOLS)


def test_missing_transaction_id_is_not_polled(client):
    response = accepted()
    response.FlatTxId.ClearField('TxId')
    client.invoke.return_value = response
    with pytest.raises(RuntimeError, match='Missing storage pool transaction IDs'):
        client.bind_storage_pools('Root', POOLS)
    assert client.invoke.call_count == 1


def test_poll_timeout_keeps_transaction_id(client):
    client.invoke.side_effect = [accepted(), msgbus.TResponse(Status=Status.MSTATUS_INPROGRESS)]
    with pytest.raises(RuntimeError, match='Timed out.*tx_id=42'):
        client.bind_storage_pools('Root', POOLS, timeout_seconds=0)


def test_startup_waits_for_expected_pool_and_kind_without_rebinding():
    client = Mock()
    cluster = SimpleNamespace(client=client, domain_name='Root')
    empty = msgbus.TResponse(Status=Status.MSTATUS_OK)
    visible = msgbus.TResponse(Status=Status.MSTATUS_OK)
    visible.PathDescription.DomainDescription.StoragePools.add(Name='pool', Kind='hdd')
    visible.PathDescription.DomainDescription.StoragePools.add(Name='extra', Kind='ssd')
    client.describe.side_effect = [empty, visible]
    KiKiMR._bind_storage_pools(cluster, POOLS, 'auth', timeout_seconds=10)
    client.bind_storage_pools.assert_called_once()
    client.describe.assert_called_with('/Root', 'auth')
    assert client.describe.call_count == 2


def test_startup_rejects_wrong_pool_kind():
    client = Mock()
    cluster = SimpleNamespace(client=client, domain_name='Root')
    response = msgbus.TResponse(Status=Status.MSTATUS_OK)
    response.PathDescription.DomainDescription.StoragePools.add(Name='pool', Kind='ssd')
    client.describe.return_value = response
    with pytest.raises(RuntimeError, match='expected.*hdd.*got.*ssd'):
        KiKiMR._bind_storage_pools(cluster, POOLS, None, timeout_seconds=0)
