import json
import subprocess
import threading
from collections import Counter
from contextlib import nullcontext
from itertools import islice
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
import ydb

from ydb.tests.stress.common.common import run_thread_workloads
from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.common.instrumented_pools import EXTENDED_RETRIES_ENV, worker_stop
from ydb.tests.stress.common.publish_metrics import MetricsCollector, MetricsPublisher
from ydb.tests.stress.oltp_workload.workload import WorkloadRunner
from ydb.tests.stress.oltp_workload.workload.type import secondary_index
from ydb.tests.stress.oltp_workload.workload.type.secondary_index_schema import (
    FIXED_SCHEMAS, generate_table, schema_schedule,
)


def test_schema_schedule():
    schedule = list(islice(schema_schedule(42), 100))
    assert schedule == list(islice(schema_schedule(42), 100))
    assert schedule != list(islice(schema_schedule(43), 100))
    assert schedule[:50] != schedule[50:]
    expected = Counter(FIXED_SCHEMAS.keys())
    assert len(expected) == 10
    expected[None] = 40
    for offset in (0, 50):
        assert Counter(schedule[offset:offset + 50]) == expected


def test_schema_schedule_crosses_worker_batches(monkeypatch):
    stop = threading.Event()
    config = secondary_index.WorkloadConfig(tables_inflight=8, idx_test_path="idx_test")
    workload = secondary_index.WorkloadSecondaryIndex(Mock(), "test", stop, config, seed=42)
    launched = {}
    lock = threading.Lock()

    def collect(name, binary, fixed_schema=None):
        with lock:
            launched[name] = fixed_schema
            # The seventh batch straddles the boundary between two blocks.
            if len(launched) == 56:
                stop.set()

    monkeypatch.setattr(workload, "run_for_table", collect)
    run_thread_workloads([workload], stop, 10)
    schedule = schema_schedule(42)
    assert launched == {f"test_{batch}_{i}": next(schedule) for batch in range(7) for i in range(8)}


def test_fixed_schemas():
    tables = {name: generate_table(42, name) for name in FIXED_SCHEMAS}
    for name, table in tables.items():
        # A new seed can change DML and online builds but never the initial DDL.
        assert table.create_sql("/Root/t") == generate_table(43, name).create_sql("/Root/t")
        assert len(table.column_names) == len(set(table.column_names)) == len(table.column_types)
        assert table.partitioned == (name in {"pk_overlap", "tenant_unique", "wide"})
        for index in table.indexes:
            assert set(index.cover).isdisjoint(index.columns)
            assert all(i >= table.primary_key_size for i in index.cover)
    assert tables["cross_cover"].coverage()["key_and_cover_tables"]
    assert [i.columns for i in tables["pk_overlap"].indexes] == [[1, 3], [2, 0, 3]]
    nullable = tables["nullable_unique"]
    assert nullable.indexes[0].unique and set(nullable.indexes[0].columns).isdisjoint(nullable.not_null)
    assert sum(i.unique for i in tables["multiple_unique"].indexes) == 3
    assert "UNIQUE SYNC ON (tenant, email) COVER (name)" in tables["tenant_unique"].create_sql("/Root/t")
    assert set(tables["indexed_defaults"].defaults) == {1, 2, 3}
    assert tables["serial_pk"].coverage()["serial_pk"]
    for name in ("serial_key_cover", "serial_unique"):
        coverage = tables[name].coverage()
        assert coverage["serial_key"] and coverage["serial_cover"]
        assert coverage["unique_tables"] == (name == "serial_unique")
    for name in ("indexed_defaults", "serial_pk", "serial_key_cover", "serial_unique", "wide"):
        assert tables[name].not_null.intersection(tables[name].defaults)

    wide = tables["wide"]
    assert len(wide.column_types) == 32 and wide.primary_key_size == 4 and len(wide.indexes) == 16
    assert all(4 in index.columns for index in wide.indexes)
    assert len({tuple(index.columns) for index in wide.indexes}) == 8
    assert len({(tuple(index.columns), tuple(index.cover)) for index in wide.indexes}) == 16
    indexed = {i for index in wide.indexes for i in index.columns + index.cover}
    assert set(range(4, 32)) - indexed == {29, 30, 31}


def test_column_expressions_are_opt_in():
    plain = generate_table(42, "indexed_defaults")
    enabled = generate_table(42, "indexed_defaults", enable_column_expressions=True)
    assert not plain.expression_defaults and not plain.generated_stored
    assert plain.online == enabled.online
    assert enabled.indexes[:len(plain.indexes)] == plain.indexes

    default, = enabled.expression_defaults
    generated, = enabled.generated_stored
    sql = enabled.create_sql("/Root/t")
    assert "expression_default Uint64 NOT NULL DEFAULT (COALESCE(RandomNumber" in sql
    assert "GENERATED ALWAYS AS (expression_default * 2ul + 1ul) STORED" in sql
    assert any(index.columns == [default] and index.cover == [generated] for index in enabled.indexes)
    assert any(index.columns == [generated] and index.cover == [default] for index in enabled.indexes)

    samples = [generate_table(seed, enable_column_expressions=True) for seed in range(50)]
    assert any(table.generated_stored for table in samples)
    assert any(not table.generated_stored for table in samples)
    for seed, table in enumerate(samples):
        assert table.online == generate_table(seed).online
        assert len(table.indexes) <= 16


def test_generated_schemas():
    # idx_test can transfer a UNIQUE key when both independent parts
    # can distinguish at least three owners or values.
    def has_three_values(parts, types):
        return len(parts) >= 2 or any(types[i] != "Bool" for i in parts)

    stats = Counter()
    pk_widths = Counter()
    index_widths = Counter()
    index_counts = Counter()
    samples = 3000
    config = secondary_index.WorkloadConfig()
    assert config.online_probability == 0.20
    for seed in range(samples):
        table = generate_table(seed, online_probability=config.online_probability)
        coverage = table.coverage()
        stats.update(coverage)
        index_counts[len(table.indexes)] += 1
        # Four-column schemas can legitimately truncate the sampled width.
        if len(table.column_types) >= 8:
            pk_widths[table.primary_key_size] += 1
            index_widths.update(len(index.columns) for index in table.indexes)
        stats["indexes"] += len(table.indexes)
        columns = set(range(len(table.column_types)))
        pk = set(range(table.primary_key_size))
        assert 1 <= len(pk) <= 4 and pk < columns
        required = table.not_null | {i for i, t in enumerate(table.column_types) if t == "Serial"}
        assert required < columns
        assert coverage["not_null_tables"] == bool(required)
        assert not pk.intersection(table.defaults)
        if table.partitioned:
            assert table.column_types[0] in ("Uint32", "Uint64", "Int32", "Int64", "Serial")

        indexed = set()
        for index in table.indexes:
            key, cover = set(index.columns), set(index.cover)
            assert 1 <= len(key) == len(index.columns) <= 4
            assert len(cover) == len(index.cover) <= 4
            # SchemeShard allows a permutation of the primary key.
            assert index.columns != list(range(table.primary_key_size))
            assert key <= columns
            assert cover <= columns - pk - key
            indexed.update(key | cover)
        if table.defaults:
            assert indexed.intersection(table.defaults)
        if "Serial" in table.column_types:
            serial = table.column_types.index("Serial")
            assert serial not in table.defaults
            assert serial in pk or serial in indexed

        if any(
            index.unique and has_three_values(pk - set(index.columns), table.column_types)
            and has_three_values(set(index.columns) - pk, table.column_types)
            for index in table.indexes
        ):
            stats["reusable"] += 1

    for name, fraction in (
        ("unique_tables", 0.30), ("serial_tables", 0.30), ("default_tables", 0.50),
        ("not_null_tables", 0.50), ("partitioned_tables", 0.25), ("online_tables", 0.20),
        ("columns_4", 0.15), ("columns_8", 0.50), ("columns_16", 0.25), ("columns_32", 0.10),
    ):
        assert stats[name] / samples == pytest.approx(fraction, abs=0.04), name
    assert stats["cover_indexes"] / stats["indexes"] == pytest.approx(0.60, abs=0.06)
    for count in (1, 2, 3, 8, 16):
        assert index_counts[count] / samples == pytest.approx(0.20, abs=0.04)
    for widths in (pk_widths, index_widths):
        for width, probability in enumerate((0.50, 0.30, 0.15, 0.05), 1):
            assert widths[width] / sum(widths.values()) == pytest.approx(probability, abs=0.03)
    assert stats["reusable"] >= 0.65 * stats["unique_tables"]
    both = stats["serial_pk"] + stats["serial_key"] + stats["serial_cover"] - stats["serial_tables"]
    assert both / stats["serial_tables"] == pytest.approx(0.15, abs=0.05)
    assert stats["serial_pk"] / stats["serial_tables"] == pytest.approx(0.25, abs=0.05)
    assert (stats["serial_key"] - both) / stats["serial_tables"] == pytest.approx(0.35, abs=0.05)
    assert stats["shared_key_tables"] and stats["key_and_cover_tables"]


@pytest.mark.parametrize("endpoint", ["localhost:2135", "grpc://localhost:2135", "grpcs://localhost:2135"])
@pytest.mark.parametrize("exit_code,error", [(1, "CheckerFailed"), (3, "IndexMismatch"), (4, "CheckerReadFailed")])
def test_checker_failure_after_report(monkeypatch, caplog, endpoint, exit_code, error):
    collector = MetricsCollector(MetricsPublisher())
    client = Mock(database="/Root", endpoint=endpoint, metrics_collector=collector)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event(), seed=42)
    schema_seed, dml_seed = workload.table_seeds("t")

    def fail_checker(command, stop, stop_file, log, timeout, on_started):
        on_started()

        def arg(option):
            return command[command.index(option) + 1]

        assert arg("-e") == endpoint
        assert arg("-d") == "/Root" and arg("-p") == "test/secondary_index"
        assert arg("-t").startswith("t_")
        assert f"`{workload.get_table_path(arg('-t'))}`" in client.query.call_args.args[0]
        assert arg("--infly") == "1" and arg("--rows") == "512"
        assert Path(arg("--stop-file")) == stop_file and not stop_file.exists()
        assert command[-1] == "stress" and "--skip-check" not in command
        report = _report(generate_table(schema_seed), dml_seed, committed=510)
        report.update(dml=900, successful_dml=898)
        Path(arg("--json")).write_text(json.dumps(report))
        log.write(b"checker found inconsistent COVER")
        return exit_code

    monkeypatch.setattr(secondary_index, "_run_process", fail_checker)
    with pytest.raises(RuntimeError, match=f"exited with code {exit_code}"):
        workload.run_for_table("t", "idx_test")
    assert not workload.stats
    assert workload.get_summary() == "Secondary index summary: tables checked=0, SUCCESS transactions=510"
    assert workload.schema_runs == {"random": 1}
    client.drop_table.assert_not_called()
    assert collector.metrics["by_operation"] == {
        "idx_test_transaction": {"success": 510, "fail": 2},
        "idx_test_transaction_retry": {"success": 0, "fail": 1},
        "idx_test_dml": {"success": 898, "fail": 2},
        "idx_test_checker": {"success": 0, "fail": 1},
    }
    assert collector.metrics["by_error_type"][error] == 1
    for marker in (
        "schema_seed=", "dml_seed=", "CREATE TABLE", "idx_test -e", "idx_test --print-queries", "inconsistent COVER",
    ):
        assert marker in caplog.text


def test_process_failure_with_broken_report(monkeypatch, caplog):
    client = Mock(database="/Root", endpoint="localhost:2135")
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event())

    def fail(command, stop, stop_file, log, timeout, on_started):
        on_started()
        Path(command[command.index("--json") + 1]).write_text("{")
        log.write(b"process failed")
        return 2

    monkeypatch.setattr(secondary_index, "_run_process", fail)
    with pytest.raises(RuntimeError, match="exited with code 2"):
        workload.run_for_table("t", "idx_test")
    assert "process failed" in caplog.text
    client.drop_table.assert_not_called()
    client.metrics_collector.record_query.assert_called_once_with(
        "idx_test_process", False, "ProcessFailed", secondary_index.__name__
    )


@pytest.mark.parametrize("shutdown", [True, False])
def test_reap_stuck_process(shutdown, tmp_path):
    stop_file = tmp_path / "stop"
    stop = threading.Event()
    if shutdown:
        stop.set()
    with patch.object(secondary_index.subprocess, "Popen") as popen, patch.object(secondary_index, "time") as clock:
        clock.monotonic.side_effect = [0, 0, 0] if shutdown else [0, 601]
        process = popen.return_value.__enter__.return_value
        process.pid = 42
        process.poll.return_value = None

        def wait(timeout=None):
            if timeout is not None:
                raise subprocess.TimeoutExpired("idx_test", timeout)
            return -9

        process.wait.side_effect = wait
        on_started = Mock()
        with pytest.raises(subprocess.TimeoutExpired):
            secondary_index._run_process(["idx_test"], stop, stop_file, Mock(), 600, on_started)
        on_started.assert_called_once_with()
        assert stop_file.exists() == shutdown
        process.terminate.assert_called_once()
        process.kill.assert_called_once()
        process.wait.assert_called_with()


def _report(table, seed, *, committed=2):
    return {
        "seed": seed, "committed": committed, "key_conflicts": 2, "attempts": committed + 2,
        "aborted_attempts": 1, "unknown_commit_attempts": 0,
        "initial_sync_indexes": len(table.indexes),
        "built_indexes": int(table.online), "rejected_unique_builds": int(table.online),
        "dml": 9, "successful_dml": 7,
    }


def test_random_table_suffix_preserves_workload(monkeypatch):
    client = Mock(database="/Root", endpoint="localhost:2135", metrics_collector=None)
    config = secondary_index.WorkloadConfig(transactions_per_table=4)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event(), config, seed=42)
    schema_seed, dml_seed = workload.table_seeds("t")
    table = generate_table(schema_seed)

    def finish(command, stop, stop_file, log, timeout, on_started):
        on_started()
        assert command[command.index("--seed") + 1] == str(dml_seed)
        path = workload.get_table_path(command[command.index("-t") + 1])
        assert client.query.call_args.args[0] == table.create_sql(path)
        Path(command[command.index("--json") + 1]).write_text(json.dumps(_report(table, dml_seed)))
        return 0

    monkeypatch.setattr(secondary_index, "_run_process", finish)
    first = workload.run_for_table("t", "idx_test")
    second = workload.run_for_table("t", "idx_test")
    assert first != second
    assert [call.args[0] for call in client.drop_table.call_args_list] == [first, second]


@pytest.mark.parametrize("extended", ["0", "1"])
def test_undetermined_create_and_drop(monkeypatch, extended):
    monkeypatch.setenv(EXTENDED_RETRIES_ENV, extended)
    with patch.object(ydb, "Driver"):
        client = InstrumentedYdbClient("localhost:2135", "/Root", use_query_service=True, enable_metrics=False)
    stop = threading.Event()
    config = secondary_index.WorkloadConfig(transactions_per_table=4)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", stop, config, seed=42)
    schema_seed, dml_seed = workload.table_seeds("t")
    table = generate_table(schema_seed)

    def finish(command, stop, stop_file, log, timeout, on_started):
        on_started()
        Path(command[command.index("--json") + 1]).write_text(json.dumps(_report(table, dml_seed)))
        return 0

    # Keep the SDK retry loop and replace only the remote session and idx_test process.
    session = Mock()
    session.execute.side_effect = [ydb.issues.Undetermined("CREATE"), [], ydb.issues.Undetermined("DROP"), []]
    monkeypatch.setattr(client.session_pool, "checkout", lambda timeout: nullcontext(session))
    monkeypatch.setattr(secondary_index, "_run_process", finish)
    token = worker_stop.set(stop)
    try:
        with patch.object(ydb.BackoffSettings, "calc_timeout", return_value=0):
            path = workload.run_for_table("t", "idx_test")
            create = table.create_sql(path)
            assert create.startswith("CREATE TABLE IF NOT EXISTS")
            assert [call.args[0] for call in session.execute.call_args_list] == [
                create, create, f"DROP TABLE IF EXISTS `{path}`", f"DROP TABLE IF EXISTS `{path}`",
            ]
            assert workload.stats["tables"] == 1
            assert not workload._pending_drops
            if extended == "1":
                stop.set()
                session.execute.side_effect = [ydb.issues.Undetermined("stopped"), []]
                with pytest.raises(ydb.issues.Undetermined, match="stopped"):
                    client.drop_table(path)
    finally:
        worker_stop.reset(token)
        client.close()


def test_undetermined_cleanup_drop():
    client = Mock(metrics_collector=None)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event())
    path = "/Root/test/secondary_index/t"
    workload._pending_drops.add(path)
    session = client.driver.table_client.session.return_value.create.return_value
    session.execute_scheme.side_effect = [ydb.issues.Undetermined("DROP"), None]
    with patch.object(secondary_index, "time") as clock, patch.object(ydb.BackoffSettings, "calc_timeout", return_value=0):
        clock.monotonic.side_effect = range(7)
        workload.drop_remaining_tables()
    first, second = session.execute_scheme.call_args_list
    assert first.args == second.args == (f"DROP TABLE IF EXISTS `{path}`",)
    assert 0 < second.kwargs["settings"].timeout < first.kwargs["settings"].timeout <= secondary_index._DROP_TIMEOUT
    assert session.delete.call_count == 2
    assert not workload._pending_drops


@pytest.mark.parametrize("report_state", ["complete", "stopped", "truncated", "missing"])
def test_timeout_preserves_report_metrics(monkeypatch, report_state):
    collector = MetricsCollector(MetricsPublisher())
    client = Mock(database="/Root", endpoint="localhost:2135", metrics_collector=collector)
    config = secondary_index.WorkloadConfig(transactions_per_table=512 if report_state == "stopped" else 4)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event(), config, seed=42)
    schema_seed, dml_seed = workload.table_seeds("t")
    failure = subprocess.TimeoutExpired("idx_test", 80)

    def time_out(command, stop, stop_file, log, timeout, on_started):
        on_started()
        path = Path(command[command.index("--json") + 1])
        if report_state in ("complete", "stopped"):
            report = _report(generate_table(schema_seed), dml_seed)
            if report_state == "stopped":
                stop.set()
                report["stopped_early"] = 1
            path.write_text(json.dumps(report))
        elif report_state == "truncated":
            path.write_text("{")
        raise failure

    monkeypatch.setattr(secondary_index, "_run_process", time_out)
    with pytest.raises(subprocess.TimeoutExpired) as exc:
        workload.run_for_table("t", "idx_test")
    assert exc.value is failure
    assert not workload.stats
    client.drop_table.assert_not_called()
    expected = {"idx_test_process": {"success": 0, "fail": 1}}
    if report_state in ("complete", "stopped"):
        expected["idx_test_transaction"] = {"success": 2, "fail": 2}
        expected["idx_test_transaction_retry"] = {"success": 0, "fail": 1}
        expected["idx_test_dml"] = {"success": 7, "fail": 2}
    assert collector.metrics["by_operation"] == expected
    assert collector.metrics["by_error_type"]["TimeoutExpired"] == 1


@pytest.mark.parametrize("requested,marked", [(True, False), (False, True), (False, False)])
def test_unexpected_partial_report(requested, marked):
    stop = threading.Event()
    if requested:
        stop.set()
    workload = secondary_index.WorkloadSecondaryIndex(Mock(), "test", stop)
    table = generate_table(42)
    report = _report(table, 1)
    report["stopped_early"] = int(marked)
    with pytest.raises(ValueError, match="early stop|transaction count"):
        workload._record_report("t", table, 1, report)
    assert not workload.stats
    workload.client.metrics_collector.record_query.assert_not_called()


def test_stop_before_first_transaction():
    stop = threading.Event()
    stop.set()
    collector = MetricsCollector(MetricsPublisher())
    workload = secondary_index.WorkloadSecondaryIndex(Mock(metrics_collector=collector), "test", stop)
    table = generate_table(42)
    report = _report(table, 1)
    report.update(stopped_early=1, attempts=0, committed=0, aborted_attempts=0, key_conflicts=0,
                  dml=0, successful_dml=0, built_indexes=0, rejected_unique_builds=0)
    workload._record_report("t", table, 1, report)
    assert workload.stats["tables"] == workload.stats["stopped_early"] == 1
    assert collector.metrics["total_queries"] == 0


@pytest.mark.parametrize("initial_delta,built,rejected", [(-1, 1, 1), (0, 1, 0), (0, 0, 2)])
def test_incomplete_index_coverage(initial_delta, built, rejected):
    table = generate_table(42)
    table.online = True
    config = secondary_index.WorkloadConfig(transactions_per_table=4)
    workload = secondary_index.WorkloadSecondaryIndex(Mock(), "test", threading.Event(), config)
    report = _report(table, 1)
    report["initial_sync_indexes"] += initial_delta
    report.update(built_indexes=built, rejected_unique_builds=rejected)
    with pytest.raises(ValueError, match="initial indexes|online="):
        workload._record_report("t", table, 1, report)
    assert not workload.stats
    workload.client.metrics_collector.record_query.assert_not_called()


@pytest.mark.parametrize("early", [True, False])
def test_report_metrics_and_shutdown_cleanup(monkeypatch, tmp_path, early):
    events = tmp_path / "events.jsonl"
    # Avoid the background timer and capture the server batch locally.
    publisher = MetricsPublisher(file_path=str(events))
    publisher.mode = "both"
    publisher._send_buffer_to_server = Mock()
    collector = MetricsCollector(publisher)
    client = Mock(database="/Root", endpoint="localhost:2135", metrics_collector=collector)
    config = secondary_index.WorkloadConfig(transactions_per_table=512 if early else 4, timeout_seconds=17)
    workload = secondary_index.WorkloadSecondaryIndex(client, "test", threading.Event(), config, seed=42)
    schema_seed, dml_seed = workload.table_seeds("t")

    def finish_on_stop(command, stop, stop_file, log, timeout, on_started):
        on_started()
        assert timeout == 17
        stop.set()
        report = _report(generate_table(schema_seed), dml_seed)
        report["stopped_early"] = int(early)
        report["unknown_commit_attempts"] = 1
        Path(command[command.index("--json") + 1]).write_text(json.dumps(report))
        return 0

    monkeypatch.setattr(secondary_index, "_run_process", finish_on_stop)
    workload.run_for_table("t", "idx_test")
    client.drop_table.assert_not_called()
    assert workload.stats["tables"] == 1
    assert workload.stats["stopped_early"] == int(early)
    assert workload.get_summary() == "Secondary index summary: tables checked=1, SUCCESS transactions=2"
    assert collector.metrics["by_operation"] == {
        "idx_test_transaction": {"success": 2, "fail": 2},
        "idx_test_transaction_retry": {"success": 0, "fail": 2},
        "idx_test_dml": {"success": 7, "fail": 2},
    }
    saved = Counter(json.loads(line)["type"] for line in events.read_text().splitlines())
    assert saved == {"success": 9, "Aborted": 1, "UnknownCommit": 1, "KeyConflict": 2, "FailedDml": 2}
    publisher.flush()
    batch = publisher._send_buffer_to_server.call_args.args[0]
    sent = Counter()
    for metric in batch.values():
        sent[metric["labels"]["type"]] += sum(metric["timeseries"].values())
    assert sent == saved


def test_partial_thread_launch_joins_started_workers():
    stop = threading.Event()
    config = secondary_index.WorkloadConfig(tables_inflight=2, idx_test_path="idx_test")
    workload = secondary_index.WorkloadSecondaryIndex(Mock(), "test", stop, config)
    first, second = Mock(), Mock()
    second.start.side_effect = RuntimeError("thread limit")
    with patch.object(secondary_index.threading, "Thread", side_effect=[first, second]):
        with pytest.raises(RuntimeError, match="thread limit"):
            workload._loop()
    assert stop.is_set()
    first.join.assert_called_once()
    second.join.assert_not_called()


def test_no_concurrent_cleanup_after_join_timeout():
    client = Mock(database="/Root")
    with pytest.raises(TimeoutError):
        with WorkloadRunner(client, "test", 0) as runner:
            runner._workloads = [Mock(is_alive=lambda: True)]
            raise TimeoutError()
    # Only the initial cleanup is safe when a worker is still using the schema.
    client.remove_recursively.assert_called_once_with("/Root/test")


def test_cleanup_preserves_workload_failure(caplog):
    client = Mock(database="/Root")
    client.remove_recursively.side_effect = [0, RuntimeError("DROP failed")]
    with pytest.raises(RuntimeError, match="checker failed"):
        with WorkloadRunner(client, "test", 0):
            raise RuntimeError("checker failed")
    assert "DROP failed" in caplog.text


def test_cleanup_failure_after_success():
    client = Mock(database="/Root")
    client.remove_recursively.side_effect = [0, RuntimeError("DROP failed")]
    with pytest.raises(RuntimeError, match="DROP failed"):
        with WorkloadRunner(client, "test", 0):
            pass
