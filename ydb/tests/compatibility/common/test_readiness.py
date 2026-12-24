from unittest.mock import ANY, Mock

import pytest

from ydb.tests.library.compatibility import fixtures
from ydb.tests.oss.ydb_sdk_import import ydb


class Clock:
    def __init__(self):
        self.now = 0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.mark.parametrize("probe_data", [False, True])
def test_readiness_waits_for_inflight_create(monkeypatch, probe_data):
    probe = fixtures.CompatibilityReadinessMixin()
    clock = Clock()
    monkeypatch.setattr(fixtures, "time", clock)
    creates = {}
    drops = []

    def execute(query, settings):
        name = query.split("`")[1]
        if query.startswith("DROP"):
            drops.append(name)
            return
        if name not in creates:
            # The server finishes CREATE after the client has timed out.
            creates[name] = clock.time() + 73
            clock.sleep(30)
            raise ydb.issues.Timeout("request timed out", [])
        if clock.time() < creates[name]:
            raise ydb.issues.Overloaded("path exists but creating right now", [])
        raise ydb.issues.AlreadyExists("path exists", [])

    probe._execute_scheme_query = execute
    probe._probe_data_plane = Mock()
    probe._wait_for_readiness(probe_data=probe_data)
    probe._wait_for_readiness(probe_data=probe_data)

    assert len(creates) == 2
    assert drops == list(creates)
    assert [args[0] for args, _ in probe._probe_data_plane.call_args_list] == (drops if probe_data else [])


def test_readiness_cleans_up_timed_out_create(monkeypatch):
    probe = fixtures.CompatibilityReadinessMixin()
    monkeypatch.setattr(fixtures, "time", Clock())
    error = ydb.issues.Overloaded("path exists but creating right now", [])
    probe._execute_scheme_query = Mock(side_effect=error)
    probe._drop_readiness_table = Mock()

    with pytest.raises(ydb.issues.Overloaded) as exc:
        probe._wait_for_readiness()

    assert exc.value is error
    probe._drop_readiness_table.assert_called_once_with("test_readiness_1", ANY, best_effort=True)
