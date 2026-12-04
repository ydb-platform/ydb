from types import SimpleNamespace

from ydb.tests.library.common.msgbus_types import MessageBusStatus
from ydb.tests.library.harness.kikimr_runner import KiKiMR


POOLS = {"dynamic_storage_pool:1": "hdd"}


class _FakePool(SimpleNamespace):
    pass


def _describe(status, pools=None, error_reason=""):
    storage_pools = [
        _FakePool(Name=name, Kind=kind)
        for name, kind in (pools or {}).items()
    ]
    return SimpleNamespace(
        Status=status,
        ErrorReason=error_reason,
        PathDescription=SimpleNamespace(
            DomainDescription=SimpleNamespace(StoragePools=storage_pools),
        ),
    )


def _bind(status, error_reason=""):
    return SimpleNamespace(
        Status=status,
        SchemeStatus=0,
        ErrorReason=error_reason,
    )


class _FakeClient(object):
    def __init__(self, describe_responses, bind_responses):
        self.describe_responses = list(describe_responses)
        self.bind_responses = list(bind_responses)
        self.describe_calls = []
        self.bind_calls = []

    def describe(self, path, token):
        self.describe_calls.append((path, token))
        if not self.describe_responses:
            raise AssertionError("unexpected describe(%r, %r)" % (path, token))
        return self.describe_responses.pop(0)

    def bind_storage_pools(self, domain_name, pools, token=None):
        self.bind_calls.append((domain_name, pools, token))
        if not self.bind_responses:
            raise AssertionError("unexpected bind_storage_pools(%r, %r)" % (domain_name, pools))
        return self.bind_responses.pop(0)


def _cluster(describe_responses, bind_responses):
    cluster = KiKiMR.__new__(KiKiMR)
    cluster._KiKiMR__configurator = SimpleNamespace(domain_name="Root")
    cluster.client = _FakeClient(describe_responses, bind_responses)
    return cluster


def test_bind_storage_pools_recovers_after_failed_bind(monkeypatch):
    monkeypatch.setattr("ydb.tests.library.common.wait_for.time.sleep", lambda _seconds: None)
    cluster = _cluster(
        describe_responses=[
            _describe(MessageBusStatus.MSTATUS_OK, pools={}),
            _describe(MessageBusStatus.MSTATUS_OK, pools={}),
            _describe(MessageBusStatus.MSTATUS_OK, pools=POOLS),
        ],
        bind_responses=[
            _bind(MessageBusStatus.MSTATUS_ERROR, error_reason="not ready"),
            _bind(MessageBusStatus.MSTATUS_OK),
        ],
    )

    KiKiMR._KiKiMR__bind_storage_pools(cluster, POOLS, token="token", timeout_seconds=5)

    assert len(cluster.client.bind_calls) == 2
    assert cluster.client.bind_calls[0] == ("Root", POOLS, "token")
    assert len(cluster.client.describe_calls) == 3
    assert all(path == "/Root" for path, _token in cluster.client.describe_calls)


def test_bind_storage_pools_waits_until_describe_shows_pools(monkeypatch):
    monkeypatch.setattr("ydb.tests.library.common.wait_for.time.sleep", lambda _seconds: None)
    cluster = _cluster(
        describe_responses=[
            _describe(MessageBusStatus.MSTATUS_OK, pools={}),
            _describe(MessageBusStatus.MSTATUS_OK, pools={}),
            _describe(MessageBusStatus.MSTATUS_OK, pools=POOLS),
        ],
        bind_responses=[
            _bind(MessageBusStatus.MSTATUS_OK),
        ],
    )

    KiKiMR._KiKiMR__bind_storage_pools(cluster, POOLS, token=None, timeout_seconds=5)

    # First attempt: bind succeeds but describe still empty; next loop sees pools.
    assert len(cluster.client.bind_calls) == 1
    assert len(cluster.client.describe_calls) == 3


def test_bind_storage_pools_raises_on_permanent_mismatch(monkeypatch):
    now = [0.0]

    def fake_sleep(seconds):
        now[0] += max(seconds, 0.1)

    monkeypatch.setattr("ydb.tests.library.common.wait_for.time.time", lambda: now[0])
    monkeypatch.setattr("ydb.tests.library.common.wait_for.time.sleep", fake_sleep)

    class _AlwaysMismatchClient(object):
        def __init__(self):
            self.describe_calls = []
            self.bind_calls = []

        def describe(self, path, token):
            self.describe_calls.append((path, token))
            return _describe(MessageBusStatus.MSTATUS_OK, pools={"other": "ssd"})

        def bind_storage_pools(self, domain_name, pools, token=None):
            self.bind_calls.append((domain_name, pools, token))
            return _bind(MessageBusStatus.MSTATUS_OK)

    cluster = KiKiMR.__new__(KiKiMR)
    cluster._KiKiMR__configurator = SimpleNamespace(domain_name="Root")
    cluster.client = _AlwaysMismatchClient()

    try:
        KiKiMR._KiKiMR__bind_storage_pools(cluster, POOLS, token="token", timeout_seconds=1)
    except AssertionError as error:
        message = str(error)
        assert "Failed to bind storage pools to /Root" in message
        assert "expected=%s" % POOLS in message
        assert cluster.client.bind_calls
        assert cluster.client.describe_calls
    else:
        raise AssertionError("expected permanent mismatch to raise")
