from unittest.mock import Mock

import pytest

from ydb.tests.stress.streaming import workload as streaming


@pytest.fixture
def make_workload(monkeypatch):
    monkeypatch.setattr(streaming.ydb, "Driver", Mock())
    monkeypatch.setattr(streaming, "InstrumentedQuerySessionPool", Mock())

    def make(**kwargs):
        workload = streaming.Workload(
            "localhost:2135",
            "/Root/db",
            60,
            10,
            "run",
            monitoring_endpoints=["http://node"],
            streamlookup=True,
            **kwargs,
        )
        workload.check_status = Mock()
        workload.slj.probe = Mock()
        return workload

    return make


def drops(workload):
    return [
        call.args[0] for call in workload.pool.execute_with_retries.call_args_list if call.args[0].startswith("DROP")
    ]


@pytest.mark.parametrize("owned", [True, False])
@pytest.mark.parametrize(
    "kind, name",
    [
        ("TOPIC", "output_topic"),
        ("EXTERNAL DATA SOURCE", "source_name"),
        ("TABLE", "table_name"),
        ("TABLE", "join_column_table"),
        ("TABLE", "output_table_loc"),
        ("STREAMING QUERY", "query_name_ext"),
        ("TOPIC", "slj_output"),
        ("TABLE", "slj_row_table"),
        ("STREAMING QUERY", "slj_row_default"),
    ],
)
def test_lost_create_acknowledgement(make_workload, owned, kind, name):
    workload = make_workload(cleanup_prefix=owned)

    def execute(sql, **kwargs):
        if sql.startswith(f"CREATE {kind} `run/{name}`"):
            raise TimeoutError("lost CREATE response")

    workload.pool.execute_with_retries.side_effect = execute
    with pytest.raises(TimeoutError, match="lost CREATE response"), workload:
        workload.loop()
    assert (f"DROP {kind} IF EXISTS `run/{name}`;" in drops(workload)) == owned
    assert "DROP TOPIC IF EXISTS `run/input_topic`;" in drops(workload)
    assert workload.driver.scheme_client.remove_directory.called == owned


def test_partial_setup_cleanup_continues_after_drop_failure(make_workload):
    workload = make_workload()

    def execute(sql, **kwargs):
        if sql.startswith("DROP STREAMING QUERY"):
            raise RuntimeError("drop failed")

    workload.pool.execute_with_retries.side_effect = execute
    with pytest.raises(RuntimeError, match="drop failed"), workload:
        workload.create_topics()
        workload.create_table()
        workload.create_streaming_query(external=True)
    assert drops(workload) == [
        "DROP STREAMING QUERY IF EXISTS `run/query_name_ext`;",
        "DROP TABLE IF EXISTS `run/table_name`;",
        "DROP TOPIC IF EXISTS `run/output_topic`;",
        "DROP TOPIC IF EXISTS `run/input_topic`;",
    ]
    workload.pool.stop.assert_called_once()
    workload.driver.stop.assert_called_once()


@pytest.mark.parametrize("runner_grace", [180, None])
def test_slow_checks_leave_time_to_drop_every_object(make_workload, monkeypatch, runner_grace):
    now = [0]
    monkeypatch.setattr(streaming.time, "monotonic", lambda: now[0])
    workload = make_workload(cleanup_prefix=True, runner_grace_seconds=runner_grace, row_only_joins=True)
    workload.write_to_input_topic = Mock()
    workload.slj.check_lookup_error = Mock()
    workload.slj.finish = lambda: now.__setitem__(0, workload.duration + (151 if runner_grace else 300))
    workload.slj.check_sensors = Mock()
    workload.read_from_output_topic = Mock()
    workload.check_output_tables = Mock()
    if runner_grace:
        with pytest.raises(TimeoutError, match="reserving time"), workload:
            workload.loop()
    else:
        with workload:
            workload.loop()
    statements = drops(workload)
    assert len(set(statements)) == len(statements) == 30
    assert all(sql.startswith("DROP STREAMING QUERY") for sql in statements[:17])
    assert "DROP TABLE IF EXISTS `run/second_row_table`;" in statements
    workload.driver.scheme_client.remove_directory.assert_called_once()
    assert workload.driver.scheme_client.remove_directory.call_args.args[0] == "/Root/db/run"


def test_extended_retries_stop_before_cleanup_reserve(make_workload, monkeypatch):
    monkeypatch.setenv("YDB_STRESS_EXTENDED_RETRIES", "1")
    now = [0]
    monkeypatch.setattr(streaming.time, "monotonic", lambda: now[0])
    workload = make_workload(cleanup_prefix=True, runner_grace_seconds=180)

    def execute(sql, **kwargs):
        if sql.startswith("CREATE"):
            retries = kwargs["retry_settings"]
            error = streaming.ydb.issues.Overloaded("overloaded during setup")
            retries.on_ydb_error_callback(error)  # Early retries still fit.
            now[0] = workload.work_deadline - 1
            retries.on_ydb_error_callback(error)
            pytest.fail("retry should have been stopped")

    workload.pool.execute_with_retries.side_effect = execute
    with pytest.raises(streaming.ydb.issues.Overloaded, match="overloaded during setup"), workload:
        workload.create_topics()
    assert drops(workload) == ["DROP TOPIC IF EXISTS `run/input_topic`;"]


def test_slow_setup_does_not_start_traffic_in_cleanup_window(make_workload, monkeypatch):
    now = [0]
    monkeypatch.setattr(streaming.time, "monotonic", lambda: now[0])
    workload = make_workload(cleanup_prefix=True, runner_grace_seconds=180)
    workload.produce_input = Mock()
    with pytest.raises(TimeoutError, match="setup left insufficient time"), workload:
        workload.create_topics()
        now[0] = workload.work_deadline - workload.duration + 1
        workload.write_to_input_topic()
    workload.produce_input.assert_not_called()
    assert len(drops(workload)) == 2
