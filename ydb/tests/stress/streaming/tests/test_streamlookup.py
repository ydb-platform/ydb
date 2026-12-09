import io
import json
from types import SimpleNamespace
from typing import Iterable

import pytest

from ydb.tests.stress.streaming.workload import streamlookup as slj


def test_oracle_composite_and_null_keys():
    rows = slj.table_rows()
    scenario = slj.Scenario("pk")
    assert slj.expected_rows(scenario, {"key": 1, "tenant": 1}, rows) == {(1, "payload-1")}
    assert slj.expected_rows(scenario, {"key": 1, "tenant": 0}, rows) == {(None, None)}
    assert slj.expected_rows(scenario, {"key": None, "tenant": 0}, rows) == {(None, None)}
    # A matched row with a null payload differs from a missing row.
    assert slj.expected_rows(scenario, {"key": 7, "tenant": 1}, rows) == {(7, None)}


def test_oracle_nonprimary_matches():
    scenario = slj.Scenario("many", multi_match=True)
    assert slj.expected_rows(scenario, {"key": 0, "tenant": 0}, slj.table_rows()) == {(0, None), (1, "payload-1")}
    assert slj.expected_rows(scenario, {"key": 128, "tenant": 0}, slj.table_rows()) == {(None, None)}


@pytest.mark.parametrize("right_id,payload", [(1, "wrong"), (2, "payload-2"), (None, None)])
def test_validator_rejects_incorrect_results(right_id: int | None, payload: str | None):
    with pytest.raises(AssertionError, match="SLJ pk"):
        slj.validate_result(
            slj.Scenario("pk"), {"key": 1, "tenant": 1}, {"right_id": right_id, "payload": payload}, slj.table_rows()
        )


def make_workload(results: Iterable[slj.Result]) -> slj.StreamLookupWorkload:
    workload = object.__new__(slj.StreamLookupWorkload)
    workload.rows: slj.Rows = slj.table_rows()
    workload.batch = 0
    workload.batch_history = {}
    messages = iter(SimpleNamespace(data=json.dumps(result)) for result in results)
    workload.reader = SimpleNamespace(receive_message=lambda **kwargs: next(messages), commit=lambda _: None)
    return workload


def result(name: str, right_id: int | None, payload: str | None) -> slj.Result:
    return dict(seq=1, batch=0, scenario=name, right_id=right_id, payload=payload)


def test_batch_checks_all_matches_and_accepts_any_member(monkeypatch: pytest.MonkeyPatch):
    scenarios = (slj.Scenario("many", multi_match=True), slj.Scenario("any", multi_match=True, any_match=True))
    monkeypatch.setattr(slj, "SCENARIOS", scenarios)
    workload = make_workload(
        [
            result("many", 1, "payload-1"),
            result("any", 1, "payload-1"),
            result("many", 1, "payload-1"),  # replay cannot hide the missing second match
            result("many", 0, None),
        ]
    )
    workload.receive_batch({1: {"key": 0, "tenant": 0}})
    assert workload.batch == 1


def test_batch_rejects_missing_matches(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("many", multi_match=True),))
    workload = make_workload([result("many", 1, "payload-1")])
    calls = iter([0, 0, slj.PROBE_TIMEOUT + 1])
    monkeypatch.setattr(slj.time, "monotonic", lambda: next(calls))
    with pytest.raises(AssertionError, match="stalled/missing"):
        workload.receive_batch({1: {"key": 0, "tenant": 0}})


def test_refresh_requires_new_values(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("pk"),))
    monkeypatch.setattr(slj.time, "sleep", lambda _: None)
    workload = make_workload([])
    workload.rows[1] = (1, 0, "updated")
    calls = []
    monkeypatch.setattr(slj.time, "monotonic", lambda: len(calls) * 2 * slj.TTL)

    def send() -> dict[int, slj.Event]:
        payload = "payload-1" if not calls else "updated"
        calls.append(payload)
        output = result("pk", 1, payload)
        output["batch"] = workload.batch
        workload.reader = SimpleNamespace(
            receive_message=lambda **kwargs: SimpleNamespace(data=json.dumps(output)), commit=lambda _: None
        )
        return {1: {"key": 1, "tenant": 1}}

    workload.send_batch = send
    workload.wait_for_refresh()
    assert calls == ["payload-1", "updated", "updated"]


@pytest.mark.parametrize("payload,passes", [("payload-1", True), ("updated", True), ("impossible", False)])
def test_late_batch_results_are_validated_across_mutation(monkeypatch: pytest.MonkeyPatch, payload: str, passes: bool):
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("pk"),))
    workload = make_workload([result("pk", 1, "payload-1")])
    workload.receive_batch({1: {"key": 1, "tenant": 1}})
    workload.rows = {**workload.rows, 1: (1, 0, "updated")}
    outputs = iter([result("pk", 1, payload), dict(result("pk", 1, "updated"), batch=1, seq=2)])
    workload.read_result = lambda: next(outputs)
    if passes:
        workload.receive_batch({2: {"key": 1, "tenant": 1}})
        assert workload.batch == 2
    else:
        with pytest.raises(AssertionError, match="impossible"):
            workload.receive_batch({2: {"key": 1, "tenant": 1}})


def test_refresh_waits_for_slow_batch_and_validates_late_output(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("pk"),))
    workload = make_workload([result("pk", 1, "payload-1")])
    workload.receive_batch({1: {"key": 1, "tenant": 1}})
    workload.rows = {**workload.rows, 1: (1, 0, "updated")}
    now = [0]
    monkeypatch.setattr(slj.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(slj.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    sent = []

    def send() -> dict[int, slj.Event]:
        sent.append(workload.batch)
        outputs = iter([result("pk", 1, "payload-1"), dict(result("pk", 1, "updated"), batch=workload.batch)])

        def read() -> slj.Result:
            now[0] += 11  # Valid results arrive after the former per-round timeout.
            return next(outputs)

        workload.read_result = read
        return {1: {"key": 1, "tenant": 1}}

    workload.send_batch = send
    workload.wait_for_refresh()
    assert sent == [1, 2]


def test_refresh_rejects_impossible_late_output(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("pk"),))
    workload = make_workload([result("pk", 1, "payload-1")])
    workload.receive_batch({1: {"key": 1, "tenant": 1}})
    workload.send_batch = lambda: {2: {"key": 1, "tenant": 1}}
    workload.read_result = lambda: result("pk", 1, "impossible")
    with pytest.raises(AssertionError, match="impossible"):
        workload.wait_for_refresh()


def test_recovery_batch_accepts_empty_table_and_validates_late_replay(monkeypatch: pytest.MonkeyPatch):
    scenario = slj.Scenario("lookup_error", error_table=True)
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([result(scenario.name, None, None)])
    workload.receive_batch({1: {"key": 1, "tenant": 1}}, restoring=scenario)
    # A delayed unmatched row is still valid for the transitional batch, while
    # the next batch must match the populated table.
    outputs = iter([result(scenario.name, None, None), dict(result(scenario.name, 1, "payload-1"), batch=1, seq=2)])
    workload.read_result = lambda: next(outputs)
    workload.receive_batch({2: {"key": 1, "tenant": 1}})
    assert workload.batch == 2


def test_recovery_does_not_relax_other_scenarios(monkeypatch: pytest.MonkeyPatch):
    restoring = slj.Scenario("lookup_error", error_table=True)
    monkeypatch.setattr(slj, "SCENARIOS", (restoring, slj.Scenario("pk")))
    workload = make_workload([result("pk", None, None)])
    with pytest.raises(AssertionError, match="SLJ pk"):
        workload.receive_batch({1: {"key": 1, "tenant": 1}}, restoring=restoring)


def test_post_recovery_probe_rejects_empty_table(monkeypatch: pytest.MonkeyPatch):
    scenario = slj.Scenario("lookup_error", error_table=True)
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([result(scenario.name, None, None)])
    workload.receive_batch({1: {"key": 1, "tenant": 1}}, restoring=scenario)
    workload.read_result = lambda: dict(result(scenario.name, None, None), batch=1, seq=2)
    with pytest.raises(AssertionError, match="SLJ lookup_error"):
        workload.receive_batch({2: {"key": 1, "tenant": 1}})


def test_recovery_batch_rejects_impossible_matches(monkeypatch: pytest.MonkeyPatch):
    scenario = slj.Scenario("lookup_error", error_table=True)
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([result(scenario.name, 1, "impossible")])
    with pytest.raises(AssertionError, match="impossible"):
        workload.receive_batch({1: {"key": 1, "tenant": 1}}, restoring=scenario)


@pytest.mark.parametrize("fullscans,passes", [(0, True), (1, False)])
def test_sensors_check_disabled_fullscan_on_all_nodes(monkeypatch: pytest.MonkeyPatch, fullscans: int, passes: bool):
    scenario = slj.Scenario("cache0", options="FullscanLimit 0 MaxCachedRows 0")
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([])
    workload.database = "/Root"
    workload.prefix = "stress"
    workload.monitoring_endpoints = ["http://node1", "http://node2"]
    calls = []

    def metrics(endpoint: str, **kwargs) -> io.BytesIO:
        calls.append(endpoint)
        sensors = []
        for component, sensor, value in [
            ("Lookup", "Miss", 10),
            ("LookupSrc", "Reqs", 2),
            ("LookupSrc", "Fullscans", fullscans),
        ]:
            labels = dict(subsystem="DqLookup", tx_id=workload.query_path(scenario), component=component, sensor=sensor)
            sensors.append(dict(labels=labels, value=value))
        return io.BytesIO(json.dumps(dict(sensors=sensors)).encode())

    monkeypatch.setattr(slj, "urlopen", metrics)
    if passes:
        workload.check_sensors()
    else:
        with pytest.raises(AssertionError):
            workload.check_sensors()
    assert len(calls) == 2
