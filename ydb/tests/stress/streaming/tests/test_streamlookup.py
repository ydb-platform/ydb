import io
import json
from types import SimpleNamespace
from typing import Iterable

import pytest

from ydb.tests.stress.streaming.workload import Workload, streamlookup as slj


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
    workload.workload = SimpleNamespace(work_deadline=float("inf"), work_timeout=lambda limit: limit)
    workload.rows: slj.Rows = slj.table_rows()
    workload.batch = 0
    workload.batch_history = {}
    workload.offsets = {}
    workload.sensor_peaks = {s.name: {"Lookup": slj.Counter(), "LookupSrc": slj.Counter()} for s in slj.SCENARIOS}
    messages = iter(SimpleNamespace(data=json.dumps(result), partition_id=0, offset=0) for result in results)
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
            receive_message=lambda **kwargs: SimpleNamespace(data=json.dumps(output), partition_id=0, offset=0),
            commit=lambda _: None,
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


@pytest.mark.parametrize("limit,size,passes", [(0, 0, True), (0, 1, False), (1, 1, True), (1, 2, False)])
def test_cache_size_is_bounded_per_task(monkeypatch: pytest.MonkeyPatch, limit: int, size: int, passes: bool):
    scenario = slj.Scenario(f"cache{limit}", options=f"FullscanLimit 0 MaxCachedRows {limit}")
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([])
    workload.database, workload.prefix = "/Root", "stress"
    workload.monitoring_endpoints = ["http://node"]
    metrics = []
    for component, sensor, value, task in [
        ("Lookup", "Miss", 10, "1"),
        ("LookupSrc", "Reqs", 2, "1"),
        ("Lookup", "Size", size, "1"),
        ("Lookup", "Size", size, "2"),
    ]:
        labels = dict(
            subsystem="DqLookup",
            tx_id=workload.query_path(scenario),
            component=component,
            sensor=sensor,
            task_id=task,
            input="0",
        )
        metrics.append(dict(labels=labels, value=value))
    monkeypatch.setattr(slj, "urlopen", lambda *args, **kwargs: io.BytesIO(json.dumps(dict(metrics=metrics)).encode()))
    if passes:
        workload.check_sensors()
    else:
        with pytest.raises(AssertionError):
            workload.check_sensors()


def final_workload(monkeypatch: pytest.MonkeyPatch, tail: list[slj.Result]) -> slj.StreamLookupWorkload:
    monkeypatch.setattr(slj, "SCENARIOS", (slj.Scenario("any", multi_match=True, any_match=True),))
    workload = make_workload([result("any", 1, "payload-1"), *tail])
    workload.send_batch = lambda: {1: {"key": 0, "tenant": 0}}
    workload.sample_sensors = lambda: None
    workload.database, workload.prefix = "/Root", "stress"
    workload.retry_counts = lambda: {workload.query_path(slj.SCENARIOS[0]): 0}
    checkpoints = iter([slj.Counter(any=1), slj.Counter(any=3)])
    workload.completed_checkpoints = lambda: next(checkpoints)
    # Every fake message advances offset by one.
    messages = iter(enumerate([result("any", 1, "payload-1"), *tail]))
    workload.reader.receive_message = lambda **kwargs: (
        lambda offset, output: SimpleNamespace(data=json.dumps(output), partition_id=0, offset=offset)
    )(*next(messages))
    workload.output_topic = "output"
    workload.driver = SimpleNamespace(
        topic_client=SimpleNamespace(
            describe_topic=lambda *args, **kwargs: SimpleNamespace(
                partitions=[
                    SimpleNamespace(partition_id=0, partition_stats=SimpleNamespace(partition_end=1 + len(tail)))
                ]
            )
        )
    )
    return workload


def test_final_probe_drains_extra_any_match(monkeypatch: pytest.MonkeyPatch):
    workload = final_workload(monkeypatch, [result("any", 0, None)])
    workload.finish()
    assert workload.offsets == {0: 2}


def test_final_probe_rejects_malformed_tail(monkeypatch: pytest.MonkeyPatch):
    workload = final_workload(monkeypatch, [result("any", 9, "wrong")])
    with pytest.raises(AssertionError, match="wrong"):
        workload.finish()


def test_final_probe_accepts_one_any_match(monkeypatch: pytest.MonkeyPatch):
    final_workload(monkeypatch, []).finish()


def test_partial_setup_cleanup_continues_after_drop_failure():
    workload = object.__new__(Workload)
    workload.slj = None
    workload.cleanup_prefix = False
    workload.pool = workload.driver = SimpleNamespace(stop=lambda: None)
    workload.created = {"STREAMING QUERY": ["query"], "TOPIC": ["topic"], "TABLE": ["table"]}
    dropped = []

    def drop(sql: str) -> None:
        dropped.append(sql)
        if "QUERY" in sql:
            raise RuntimeError("drop failed")

    workload.execute_drop = drop
    with pytest.raises(RuntimeError, match="drop failed"), workload:
        pass
    assert dropped == [
        "DROP STREAMING QUERY IF EXISTS `query`;",
        "DROP TOPIC IF EXISTS `topic`;",
        "DROP TABLE IF EXISTS `table`;",
    ]


@pytest.mark.parametrize("restart", [False, True])
def test_final_drain_tolerates_coordinator_recovery(monkeypatch: pytest.MonkeyPatch, restart: bool):
    workload = final_workload(monkeypatch, [result("any", 0, None)])
    path = workload.query_path(slj.SCENARIOS[0])
    retries = iter([{path: 0}, {path: int(restart)}, {path: int(restart)}])
    workload.retry_counts = lambda: next(retries)
    checkpoints = iter([slj.Counter(any=3), slj.Counter(any=1), slj.Counter(any=3)])
    workload.completed_checkpoints = lambda: next(checkpoints)
    workload.finish()
    assert workload.batch == 1
    assert workload.offsets == {0: 2}


def test_reader_redelivery_does_not_move_drain_offset_backwards():
    workload = make_workload([])
    messages = iter(
        SimpleNamespace(data=json.dumps(result("any", 1, "payload-1")), partition_id=0, offset=offset)
        for offset in (2, 0, 2)
    )
    workload.reader.receive_message = lambda **kwargs: next(messages)
    for _ in range(3):
        workload.read_result()
        assert workload.offsets == {0: 3}


def test_slow_probe_cannot_skip_mutation(monkeypatch: pytest.MonkeyPatch):
    workload = make_workload([])
    now = [0.0]
    monkeypatch.setattr(slj.time, "monotonic", lambda: now[0])
    stop = slj.StopEvent()
    calls = []

    def probe() -> None:
        now[0] = 61.0
        stop.set()  # The producer finishes while this probe is in flight.

    workload.probe = probe
    workload.mutate = lambda: calls.append("mutate")
    workload.run(stop, 60.0)
    assert calls == ["mutate"]


def test_recovery_allows_empty_table_for_older_batches_only_in_error_query(monkeypatch: pytest.MonkeyPatch):
    scenario = slj.Scenario("lookup_error", error_table=True)
    monkeypatch.setattr(slj, "SCENARIOS", (scenario, slj.Scenario("pk")))
    workload = make_workload([])
    workload.database, workload.prefix = "/Root", "stress"
    workload.batch_history[0] = ({1: {"key": 1, "tenant": 1}}, (workload.rows,), None)
    workload.batch = 1
    states = iter([SimpleNamespace(RetryCount=0, Issues=""), SimpleNamespace(RetryCount=1, Issues="table missing")])
    workload.workload.execute = lambda sql: [SimpleNamespace(rows=[next(states)])] if sql.startswith("SELECT") else None
    workload.send_batch = lambda: {}
    workload.create_table = lambda scenario: None
    workload.receive_batch = lambda events, restoring: None
    workload.probe = lambda: None
    workload.check_lookup_error()
    workload.validate_late_result(result(scenario.name, None, None))
    with pytest.raises(AssertionError):
        workload.validate_late_result(result("pk", None, None))
    # Fresh post-recovery inputs retain strict validation.
    workload.reader = SimpleNamespace(
        receive_message=lambda **kwargs: SimpleNamespace(
            data=json.dumps(dict(result(scenario.name, None, None), batch=1, seq=2)), partition_id=0, offset=0
        ),
        commit=lambda _: None,
    )
    del workload.receive_batch
    with pytest.raises(AssertionError, match="SLJ lookup_error"):
        workload.receive_batch({2: {"key": 1, "tenant": 1}})


@pytest.mark.parametrize("fullscan", [False, True])
@pytest.mark.parametrize("activity", [False, True])
def test_sensor_activity_survives_actor_counter_reset(monkeypatch: pytest.MonkeyPatch, fullscan: bool, activity: bool):
    scenario = slj.Scenario("probe", options="" if fullscan else "FullscanLimit 0")
    monkeypatch.setattr(slj, "SCENARIOS", (scenario,))
    workload = make_workload([])
    workload.database, workload.prefix = "/Root", "stress"
    workload.monitoring_endpoints = ["http://node"]
    snapshots = iter([(10 * activity, 2 * activity, int(fullscan and activity)), (0, 0, 0)])

    def metrics(*args, **kwargs) -> io.BytesIO:
        misses, requests, fullscans = next(snapshots)
        sensors = [
            dict(
                labels=dict(
                    subsystem="DqLookup", tx_id=workload.query_path(scenario), component=component, sensor=sensor
                ),
                value=value,
            )
            for component, sensor, value in [
                ("Lookup", "Miss", misses),
                ("LookupSrc", "Reqs", requests),
                ("LookupSrc", "Fullscans", fullscans),
            ]
        ]
        return io.BytesIO(json.dumps(dict(sensors=sensors)).encode())

    monkeypatch.setattr(slj, "urlopen", metrics)
    workload.sample_sensors()
    # Idle replacement actors now report only zeroes. Activity must have
    # been observed at least once; zero-only snapshots must still fail.
    if activity:
        workload.check_sensors()
        assert workload.sensor_peaks[scenario.name]["Lookup"]["Miss"] == 10
    else:
        with pytest.raises(AssertionError):
            workload.check_sensors()


def test_probe_samples_sensors_after_validating_results():
    workload = make_workload([])
    calls = []
    workload.send_batch = lambda: {}
    workload.receive_batch = lambda events: calls.append("validated")
    workload.sample_sensors = lambda: calls.append("sampled")
    workload.probe()
    assert calls == ["validated", "sampled"]
